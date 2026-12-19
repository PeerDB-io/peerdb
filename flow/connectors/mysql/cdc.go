package connmysql

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/opcode"
	tidbtypes "github.com/pingcap/tidb/pkg/types"
	_ "github.com/pingcap/tidb/pkg/types/parser_driver"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/text/encoding"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils/monitoring"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	mysql_validation "github.com/PeerDB-io/peerdb/flow/pkg/mysql"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

const (
	defaultBinlogHeartbeatPeriod = time.Minute
	mysqlUTCTimestampLayout      = "2006-01-02 15:04:05.000000"
)

const mariadbPartialRowDataEvent replication.EventType = 172

const clockOffsetTTL = time.Hour

// getMySQLClockOffset returns the cached difference between the source server
// clock and this process's clock.
func (c *MySqlConnector) getMySQLClockOffset(ctx context.Context) (time.Duration, error) {
	if time.Since(c.clockOffsetUpdatedAt) < clockOffsetTTL {
		return c.clockOffset, nil
	}
	offset, err := c.queryMySQLClockOffset(ctx)
	if err != nil {
		return c.clockOffset, err
	}
	c.clockOffset = offset
	c.clockOffsetUpdatedAt = time.Now()
	return offset, nil
}

// SourceClockOffset implements connectors.SourceClockOffsetConnector.
func (c *MySqlConnector) SourceClockOffset(ctx context.Context) (time.Duration, error) {
	return c.getMySQLClockOffset(ctx)
}

// queryMySQLClockOffset estimates the difference between the source server clock
// and this process's clock.
func (c *MySqlConnector) queryMySQLClockOffset(ctx context.Context) (time.Duration, error) {
	requestStarted := time.Now()
	result, err := c.Execute(ctx, "SELECT UTC_TIMESTAMP(6)")
	responseReceived := time.Now()
	if err != nil {
		return 0, fmt.Errorf("failed to query MySQL server time: %w", err)
	}
	if result == nil || result.RowNumber() != 1 {
		return 0, fmt.Errorf("expected one MySQL server time row")
	}

	serverTimestamp, err := result.GetString(0, 0)
	if err != nil {
		return 0, fmt.Errorf("failed to read MySQL server time: %w", err)
	}
	serverTime, err := time.ParseInLocation(mysqlUTCTimestampLayout, serverTimestamp, time.UTC)
	if err != nil {
		return 0, fmt.Errorf("failed to parse MySQL server time %q: %w", serverTimestamp, err)
	}

	return serverTime.Sub(requestStarted.Add(responseReceived.Sub(requestStarted) / 2)), nil
}

const (
	partialRowsHeaderLen        = 4 + 4 + 1
	partialRowFlagOrigEventSize = 0x01
	binlogCommonHeaderLen       = 19
	rowsEventTableIDSize        = 6
)

// parsePartialRowEventTableID extracts the source table id from a MariaDB PARTIAL_ROW_DATA_EVENT
//
//	[0:4]  total_fragments (uint32 LE)
//	[4:8]  seq_no          (uint32 LE, 1-based)
//	[8]    flags           (bit 0 = FL_ORIG_EVENT_SIZE)
//	[9:17] original size   (present only when FL_ORIG_EVENT_SIZE is set, i.e. on the first fragment)
//	then   content         (first fragment: embedded rows event = 19-byte header + post-header)
//
// The embedded rows-event post-header begins with a 6-byte little-endian table id.
func parsePartialRowEventTableID(data []byte) (uint64, uint32, bool) {
	if len(data) < partialRowsHeaderLen {
		return 0, 0, false
	}
	totalFragments := binary.LittleEndian.Uint32(data[0:4])
	seqNo := binary.LittleEndian.Uint32(data[4:8])
	flags := data[8]
	if seqNo != 1 {
		// continuation fragment: carries only raw row data, no embedded header, so no table id
		return 0, totalFragments, false
	}
	contentStart := partialRowsHeaderLen
	if flags&partialRowFlagOrigEventSize != 0 {
		contentStart += 8
	}
	tableIDStart := contentStart + binlogCommonHeaderLen
	if len(data) < tableIDStart+rowsEventTableIDSize {
		return 0, totalFragments, false
	}
	return mysql.FixedLengthInt(data[tableIDStart : tableIDStart+rowsEventTableIDSize]), totalFragments, true
}

const (
	queryStatusVarFlags2  = 0
	queryStatusVarSQLMode = 1
)

const (
	OnlineSchemaMigrationToolGhOst = "gh-ost"
	OnlineSchemaMigrationToolPtOsc = "pt-online-schema-change"
	OnlineSchemaMigrationToolOther = "other"
)

// sqlModeFromStatusVars extracts the sql_mode bitmask from a QueryEvent's status vars.
// Both MySQL and MariaDB guarantee status vars are written in increasing order,
// so we only need to parse 0 and 1 to get to 1
// https://dev.mysql.com/doc/dev/mysql-server/latest/classmysql_1_1binlog_1_1event_1_1Query__event.html#Query_event_binary_format
// https://github.com/MariaDB/server/blob/c3ec2dc368a8c7165cdbea58208eb828e76ebc57/sql/log_event_server.cc#L1083-L1087
func sqlModeFromStatusVars(statusVars []byte) (uint64, bool) {
	for pos := 0; pos < len(statusVars); {
		code := statusVars[pos]
		pos++

		switch code {
		case queryStatusVarFlags2:
			pos += 4
		case queryStatusVarSQLMode:
			if pos+8 > len(statusVars) {
				return 0, false
			}
			return binary.LittleEndian.Uint64(statusVars[pos : pos+8]), true
		default:
			return 0, false
		}

		if pos > len(statusVars) {
			return 0, false
		}
	}
	return 0, false
}

func setParserSQLModeFromStatusVars(mysqlParser *parser.Parser, statusVars []byte) {
	var sqlMode tidbmysql.SQLMode
	if mode, ok := sqlModeFromStatusVars(statusVars); ok && mode&uint64(tidbmysql.ModeANSIQuotes) != 0 {
		sqlMode = tidbmysql.ModeANSIQuotes
	}
	mysqlParser.SetSQLMode(sqlMode)
}

func parseSQL(parser *parser.Parser, query []byte) ([]ast.StmtNode, []error, error) {
	// TIDB parser errors on null-terminated strings
	trimmedQuery := shared.UnsafeFastReadOnlyBytesToString(bytes.TrimRight(query, "\x00"))
	return parser.ParseSQL(trimmedQuery)
}

func (c *MySqlConnector) GetTableSchema(
	ctx context.Context,
	env map[string]string,
	version uint32,
	system protos.TypeSystem,
	tableMappings []*protos.TableMapping,
) (map[string]*protos.TableSchema, error) {
	res := make(map[string]*protos.TableSchema, len(tableMappings))
	for _, tm := range tableMappings {
		tableSchema, err := c.getTableSchemaForTable(ctx, env, tm, system, version)
		if err != nil {
			c.logger.Info("error fetching schema", slog.String("table", tm.SourceTableIdentifier), slog.Any("error", err))
			return nil, err
		}
		res[tm.SourceTableIdentifier] = tableSchema
		c.logger.Info("fetched schema", slog.String("table", tm.SourceTableIdentifier))
	}

	return res, nil
}

// hasLongText reports whether a columns result, with column_name and column_type as its first two columns,
// has a LONGTEXT column outside exclude, the only type MariaDB's JSON alias creates
func hasLongText(rs *mysql.Result, exclude []string) bool {
	for idx := range rs.RowNumber() {
		if columnType, err := rs.GetString(idx, 1); err == nil && strings.EqualFold(columnType, "longtext") {
			if name, err := rs.GetString(idx, 0); err == nil && !slices.Contains(exclude, name) {
				return true
			}
		}
	}
	return false
}

// getMariaDBJSONColumns returns the LONGTEXT columns of a MariaDB table that carry a json_valid check constraint
func (c *MySqlConnector) getMariaDBJSONColumns(
	ctx context.Context, schema string, table string, version uint32,
) ([]string, error) {
	if c.config.Flavor != protos.MySqlFlavor_MYSQL_MARIA || version < shared.InternalVersion_MariaDBJSONColumns {
		return nil, nil
	}
	cmp, err := c.CompareServerVersion(ctx, mysql_validation.MariaDBMinVersionForJSONCheck)
	if err != nil {
		return nil, err
	}
	if cmp < 0 {
		return nil, nil
	}
	rs, err := c.Execute(ctx, fmt.Sprintf(`
		select check_clause from information_schema.check_constraints
		where constraint_schema = '%s' and table_name = '%s'`,
		mysql.Escape(schema), mysql.Escape(table)))
	if err != nil {
		return nil, fmt.Errorf("failed to read the check constraints of %s.%s: %w", schema, table, err)
	}
	var columns []string
	for idx := range rs.RowNumber() {
		clause, err := rs.GetString(idx, 0)
		if err != nil {
			return nil, err
		}
		if column, ok := jsonValidCheckColumn(clause); ok {
			columns = append(columns, column)
		}
	}
	return columns, nil
}

func (c *MySqlConnector) getTableSchemaForTable(
	ctx context.Context,
	env map[string]string,
	tm *protos.TableMapping,
	system protos.TypeSystem,
	mirrorVersion uint32,
) (*protos.TableSchema, error) {
	qualifiedTable, err := common.ParseTableIdentifier(tm.SourceTableIdentifier)
	if err != nil {
		return nil, err
	}

	nullableEnabled, err := internal.PeerDBNullable(ctx, env)
	if err != nil {
		return nil, err
	}

	// CAST(... AS BINARY) forces a case-sensitive, collation-independent comparison on the join keys so it works with
	// lower_case_table_names=0. The LEFT JOIN leaves seq_in_index NULL for non-primary-key columns.
	rs, err := c.Execute(ctx, fmt.Sprintf(`
		select c.column_name, c.column_type, c.is_nullable, c.numeric_precision, c.numeric_scale, s.seq_in_index
		from information_schema.columns c
		left join information_schema.statistics s
			on cast(s.table_schema as binary) = cast(c.table_schema as binary)
			and s.table_schema = c.table_schema
			and s.table_name  = c.table_name
			and cast(s.table_name as binary) = cast(c.table_name as binary)
			and cast(s.column_name as binary) = cast(c.column_name as binary)
			and s.index_name = 'PRIMARY'
		where c.table_schema = '%s' and c.table_name = '%s'
		order by c.ordinal_position`,
		mysql.Escape(qualifiedTable.Namespace), mysql.Escape(qualifiedTable.Table)))
	if err != nil {
		return nil, err
	}
	columns := make([]*protos.FieldDescription, 0, rs.RowNumber())
	type pkEntry struct {
		name       string
		seqInIndex int64
	}

	binlogRowMetadataSupported, err := c.IsBinlogRowMetadataSupported(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to determine if binlog row metadata is supported: %w", err)
	}
	var jsonColumns []string
	if hasLongText(rs, tm.Exclude) {
		jsonColumns, err = c.getMariaDBJSONColumns(ctx, qualifiedTable.Namespace, qualifiedTable.Table, mirrorVersion)
		if err != nil {
			return nil, err
		}
	}

	var primaryEntries []pkEntry
	for idx := range rs.RowNumber() {
		columnName, err := rs.GetString(idx, 0)
		if err != nil {
			return nil, err
		}
		if slices.Contains(tm.Exclude, columnName) {
			continue
		}

		dataType, err := rs.GetString(idx, 1)
		if err != nil {
			return nil, err
		}
		isNullable, err := rs.GetString(idx, 2)
		if err != nil {
			return nil, err
		}
		numericPrecision, err := rs.GetInt(idx, 3)
		if err != nil {
			return nil, err
		}
		numericScale, err := rs.GetInt(idx, 4)
		if err != nil {
			return nil, err
		}
		qkind, err := QkindFromMysqlColumnType(dataType, binlogRowMetadataSupported, mirrorVersion)
		if err != nil {
			return nil, err
		}
		qkind = mariaDBJSONKind(qkind, columnName, dataType, jsonColumns)

		column := &protos.FieldDescription{
			Name:         columnName,
			Type:         string(qkind),
			TypeModifier: datatypes.MakeNumericTypmod(int32(numericPrecision), int32(numericScale)),
			Nullable:     isNullable == "YES",
		}
		columns = append(columns, column)

		seqIsNull, err := rs.IsNull(idx, 5)
		if err != nil {
			return nil, err
		}
		if !seqIsNull {
			seq, err := rs.GetInt(idx, 5)
			if err != nil {
				return nil, err
			}
			primaryEntries = append(primaryEntries, pkEntry{name: columnName, seqInIndex: seq})
		}
	}

	slices.SortFunc(primaryEntries, func(a, b pkEntry) int {
		return cmp.Compare(a.seqInIndex, b.seqInIndex)
	})
	primary := make([]string, len(primaryEntries))
	for i, e := range primaryEntries {
		primary[i] = e.name
	}

	return &protos.TableSchema{
		TableIdentifier:       tm.SourceTableIdentifier,
		PrimaryKeyColumns:     primary,
		IsReplicaIdentityFull: false,
		System:                system,
		NullableEnabled:       nullableEnabled,
		Columns:               columns,
	}, nil
}

func (c *MySqlConnector) EnsurePullability(
	ctx context.Context, req *protos.EnsurePullabilityBatchInput,
) (*protos.EnsurePullabilityBatchOutput, error) {
	return nil, nil
}

func (c *MySqlConnector) ExportTxSnapshot(
	context.Context, string, []*protos.TableMapping, map[string]string,
) (*protos.ExportTxSnapshotOutput, any, error) {
	// https://dev.mysql.com/doc/refman/8.4/en/replication-howto-masterstatus.html
	return nil, nil, nil
}

func (c *MySqlConnector) FinishExport(any) error {
	return nil
}

func (c *MySqlConnector) SetupReplication(
	ctx context.Context,
	catalogPool shared.CatalogPool,
	req *protos.SetupReplicationInput,
) (model.SetupReplicationResult, error) {
	var gtidModeOn bool
	if c.config.ReplicationMechanism == protos.MySqlReplicationMechanism_MYSQL_AUTO {
		var err error
		gtidModeOn, err = c.GetGtidModeOn(ctx)
		if err != nil {
			return model.SetupReplicationResult{}, fmt.Errorf("[mysql] SetupReplication failed to get gtid_mode: %w", err)
		}
	} else {
		gtidModeOn = c.config.ReplicationMechanism == protos.MySqlReplicationMechanism_MYSQL_GTID
	}
	var lastOffsetText string
	if gtidModeOn {
		set, err := c.GetMasterGTIDSet(ctx)
		if err != nil {
			return model.SetupReplicationResult{}, fmt.Errorf("[mysql] SetupReplication failed to GetMasterGTIDSet: %w", err)
		}
		lastOffsetText = set.String()
	} else {
		pos, err := c.GetMasterPos(ctx)
		if err != nil {
			return model.SetupReplicationResult{}, fmt.Errorf("[mysql] SetupReplication failed to GetMasterPos: %w", err)
		}
		lastOffsetText = posToOffsetText(pos)
	}
	if err := c.SetLastOffset(
		ctx, req.FlowJobName, model.CdcCheckpoint{Text: lastOffsetText},
	); err != nil {
		return model.SetupReplicationResult{}, fmt.Errorf("[mysql] SetupReplication failed to SetLastOffset: %w", err)
	}

	return model.SetupReplicationResult{}, nil
}

func (c *MySqlConnector) SetupReplConn(context.Context, map[string]string) error {
	// mysql code will spin up new connection for each normalize for now
	return nil
}

func (c *MySqlConnector) startSyncer(ctx context.Context, env map[string]string, tables pipeTables) (*binlogSyncer, error) {
	var tlsConfig *tls.Config
	if c.needToVerifyTls() {
		var err error
		tlsConfig, err = common.CreateTlsConfig(
			tls.VersionTLS12, c.config.RootCa, c.config.Host, c.config.TlsHost, c.config.SkipCertVerification,
			nil,
		)
		if err != nil {
			return nil, err
		}
	}
	config := c.config
	if c.rdsAuth != nil {
		c.logger.Info("Setting up IAM auth for MySQL replication")
		host := c.config.Host
		if c.config.TlsHost != "" {
			host = c.config.TlsHost
		}
		token, err := utils.GetRDSToken(ctx, utils.RDSConnectionConfig{
			Host: host,
			Port: config.Port,
			User: config.User,
		}, c.rdsAuth, "MYSQL")
		if err != nil {
			return nil, err
		}
		config = proto.CloneOf(config)
		config.Password = token
	}
	host := config.Host
	if c.cloudSQLDialer != nil {
		c.logger.Info("Setting up Cloud SQL IAM auth for MySQL replication")
		// no password, the connector authenticates with an ephemeral client certificate,
		// and it ignores the address it is asked to dial
		config = proto.CloneOf(config)
		config.Password = ""
		host = internal.CloudSQLConnectorPlaceholderHost
	}

	eventCacheCount, err := internal.PeerDBMySQLEventCacheCount(ctx, env)
	if err != nil {
		return nil, fmt.Errorf("failed to get event cache count: %w", err)
	}

	var serverId uint32
	if c.config.ServerId != nil {
		serverId = *c.config.ServerId
	} else {
		// If the configuration doesn't specify a server_id value, fallback to
		// default behavior of generating a random server_id in the range [1000, MaxUint32).
		// Range reference: https://dev.mysql.com/doc/refman/9.7/en/replication-options.html#sysvar_server_id
		serverId = 1000 + rand.Uint32()%(math.MaxUint32-1000) //nolint:gosec // G404: server_id does not require cryptographic randomness
	}

	return newBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID:              serverId,
		Flavor:                c.Flavor(),
		Host:                  host,
		Port:                  uint16(config.Port),
		User:                  config.User,
		Password:              config.Password,
		Logger:                internal.SlogLoggerFromCtx(ctx),
		Dialer:                c.Dialer(),
		DisableRetrySync:      true,
		UseDecimal:            true,
		ParseTime:             true,
		VerifyChecksum:        true,
		RenderJSONAsMySQLText: true,
		TLSConfig:             tlsConfig,
		HeartbeatPeriod:       c.binlogHeartbeatPeriod,
		EventCacheCount:       eventCacheCount,
		RowsEventDecodeFunc:   tables.decodeRowsEvent,
	}, c.ssh.IsActive()), nil
}

var errBinlogSyncerClosing = errors.New("binlog syncer is closing")

// binlogSyncer skips go-mysql's shutdown KILL over SSH by rejecting new
// dials after Close begins. go-mysql normally opens a separate connection
// to kill the binlog dump thread. Over SSH, opening that connection requires
// a reply on the same TCP connection that carries the binlog stream.
// Queued binlog data can delay the reply long enough to trigger
// closeSyncerWithTimeout and force-close the entire tunnel.
// New binlogSyncer on the next batch will still have to wait for the
// previously queued data to arrive before it can process new events.
//
// Closing the existing binlog channel lets the SSH server close its MySQL
// connection, so the dump thread can terminate without an explicit KILL.
type binlogSyncer struct {
	*replication.BinlogSyncer
	closing atomic.Bool
}

func newBinlogSyncer(cfg replication.BinlogSyncerConfig, overSSH bool) *binlogSyncer {
	s := &binlogSyncer{}
	if overSSH {
		dial := cfg.Dialer
		cfg.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
			if s.closing.Load() {
				return nil, errBinlogSyncerClosing
			}
			return dial(ctx, network, address)
		}
	}
	s.BinlogSyncer = replication.NewBinlogSyncer(cfg)
	return s
}

func (s *binlogSyncer) Close() {
	s.closing.Store(true)
	s.BinlogSyncer.Close()
}

func (c *MySqlConnector) startStreaming(
	ctx context.Context,
	pos string,
	env map[string]string,
	tables pipeTables,
) (*binlogSyncer, *replication.BinlogStreamer, mysql.GTIDSet, mysql.Position, error) {
	parsedOffset, err := parseReplicationOffsetText(c.Flavor(), pos)
	if err != nil {
		return nil, nil, nil, mysql.Position{}, err
	}

	switch parsedOffset.mechanism {
	case protos.MySqlReplicationMechanism_MYSQL_FILEPOS.String():
		return c.startCdcStreamingFilePos(ctx, parsedOffset.pos, env, tables)
	case protos.MySqlReplicationMechanism_MYSQL_GTID.String():
		skipGTIDs, err := internal.PeerDBMySQLSkipGTIDSet(ctx, env)
		if err != nil {
			return nil, nil, nil, mysql.Position{}, err
		}
		if skipGTIDs != "" {
			if err := parsedOffset.gset.Update(skipGTIDs); err != nil {
				return nil, nil, nil, mysql.Position{},
					fmt.Errorf("failed to merge PEERDB_MYSQL_SKIP_GTID_SET %q into offset: %w", skipGTIDs, err)
			}
			c.logger.Info("[mysql] skipping GTID transactions per PEERDB_MYSQL_SKIP_GTID_SET",
				slog.String("skipGTIDSet", skipGTIDs),
				slog.String("offset", parsedOffset.gset.String()))
		}
		return c.startCdcStreamingGtid(ctx, parsedOffset.gset, env, tables)
	default:
		return nil, nil, nil, mysql.Position{}, fmt.Errorf("empty mysql replication offset")
	}
}

func (c *MySqlConnector) startCdcStreamingFilePos(
	ctx context.Context,
	pos mysql.Position,
	env map[string]string,
	tables pipeTables,
) (*binlogSyncer, *replication.BinlogStreamer, mysql.GTIDSet, mysql.Position, error) {
	syncer, err := c.startSyncer(ctx, env, tables)
	if err != nil {
		return nil, nil, nil, mysql.Position{}, err
	}
	stream, err := syncer.StartSync(pos)
	if err != nil {
		syncer.Close()
		return nil, nil, nil, mysql.Position{}, exceptions.NewMySQLExecuteError(err)
	}
	return syncer, stream, nil, pos, nil
}

func (c *MySqlConnector) startCdcStreamingGtid(
	ctx context.Context,
	gset mysql.GTIDSet,
	env map[string]string,
	tables pipeTables,
) (*binlogSyncer, *replication.BinlogStreamer, mysql.GTIDSet, mysql.Position, error) {
	syncer, err := c.startSyncer(ctx, env, tables)
	if err != nil {
		return nil, nil, nil, mysql.Position{}, err
	}
	// the syncer mutates its set concurrently
	stream, err := syncer.StartSyncGTID(gset.Clone())
	if err != nil {
		syncer.Close()
		return nil, nil, nil, mysql.Position{}, exceptions.NewMySQLExecuteError(err)
	}
	return syncer, stream, gset, mysql.Position{}, nil
}

// closeSyncerWithTimeout limits how long the caller waits for syncer.Close.
// If shutdown stalls, it closes the SSH tunnel to unblock pending I/O.
// Keep this fallback even though binlogSyncer skips the shutdown KILL over
// SSH: closing the existing channel can still block on a stalled transport.
func (c *MySqlConnector) closeSyncerWithTimeout(syncer *binlogSyncer, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		syncer.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		c.logger.Error("[mysql] syncer.Close hung, force-closing SSH tunnel to unblock")
		_ = c.ssh.Close()
	}
}

func (c *MySqlConnector) UpdateReplStateLastOffset(ctx context.Context, lastOffset model.CdcCheckpoint) error {
	flowName := ctx.Value(shared.FlowNameKey).(string)
	return c.SetLastOffset(ctx, flowName, lastOffset)
}

func (c *MySqlConnector) PullFlowCleanup(ctx context.Context, jobName string) error {
	return nil
}

func (c *MySqlConnector) PullRecords(
	ctx context.Context,
	catalogPool shared.CatalogPool,
	otelManager *otel_metrics.OtelManager,
	req *model.PullRecordsRequest[model.RecordItems],
) error {
	defer req.RecordStream.Close()

	sourceSchemaAsDestinationColumn, err := internal.PeerDBSourceSchemaAsDestinationColumn(ctx, req.Env)
	if err != nil {
		return err
	}
	nativeJSONEnabled, err := internal.PeerDBEnableClickHouseJSON(ctx, req.Env)
	if err != nil {
		return err
	}

	binlogStalenessThreshold, err := internal.PeerDBMySQLBinlogStalenessSeconds(ctx, req.Env)
	if err != nil {
		return err
	}

	isMariaDb := c.Flavor() == mysql.MariaDBFlavor
	binlogRowMetadataSupported, err := c.IsBinlogRowMetadataSupported(ctx)
	if err != nil {
		return fmt.Errorf("failed to determine if binlog row metadata is supported: %w", err)
	}

	mysqlClockOffset, err := c.getMySQLClockOffset(ctx)
	if err != nil {
		c.logger.Warn("failed to calculate MySQL clock offset",
			slog.Any("error", err))
	}

	tables := newPipeTables(req)
	syncer, mystream, gset, pos, err := c.startStreaming(ctx, req.LastOffset.Text, req.Env, tables)
	if err != nil {
		return err
	}
	defer c.closeSyncerWithTimeout(syncer, 10*time.Second)

	c.logger.Info("[mysql] PullRecords started streaming")

	var skewLossReported bool
	var coercionReported bool
	var updatedOffset string
	var inTx bool
	var recordCount uint32

	// set when a tx is preventing us from respecting the timeout, immediately exit after we see inTx false
	var overtime bool
	var totalFetchedBytes atomic.Int64
	var processStart time.Time
	pullStart := time.Now()
	defer func() {
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(
			attribute.Int64(otel_metrics.RowsInBatchKey, int64(recordCount)),
			attribute.Int64(otel_metrics.BytesPulledKey, totalFetchedBytes.Load()),
		)
		if updatedOffset != "" {
			span.SetAttributes(attribute.String(otel_metrics.GtidKey, updatedOffset))
		}
		c.logger.Info("[mysql] PullRecords finished streaming",
			slog.Uint64("records", uint64(recordCount)),
			slog.Int64("bytes", totalFetchedBytes.Load()),
			slog.Int("channelLen", req.RecordStream.ChannelLen()),
			slog.Float64("elapsedMinutes", time.Since(pullStart).Minutes()))
	}()

	shutdown := common.Interval(ctx, time.Minute, func() {
		c.logger.Info("[mysql] pulling records",
			slog.Uint64("records", uint64(recordCount)),
			slog.Int64("bytes", totalFetchedBytes.Load()),
			slog.Int("channelLen", req.RecordStream.ChannelLen()),
			slog.Float64("elapsedMinutes", time.Since(pullStart).Minutes()))
	})
	defer shutdown()

	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, binlogStalenessThreshold)
	//nolint:gocritic // cancelTimeout is rebound, do not defer cancelTimeout()
	defer func() {
		cancelTimeout()
	}()
	resetTimeout := func(d time.Duration) {
		cancelTimeout()
		timeoutCtx, cancelTimeout = context.WithTimeout(ctx, d)
	}

	addRecord := func(ctx context.Context, record model.Record[model.RecordItems]) error {
		recordCount += 1
		addStart := time.Now()
		otelManager.Metrics.CDCProcessTimeCounter.Add(ctx, int64(addStart.Sub(processStart)))
		if err := req.RecordStream.AddRecord(ctx, record); err != nil {
			return err
		}
		processStart = time.Now()
		otelManager.Metrics.CDCAddRecordTimeCounter.Add(ctx, int64(processStart.Sub(addStart)))
		if recordCount == 1 {
			resetTimeout(req.IdleTimeout)
		}
		if recordCount%50000 == 0 {
			c.logger.Info("[mysql] PullRecords streaming",
				slog.Uint64("records", uint64(recordCount)),
				slog.Int64("bytes", totalFetchedBytes.Load()),
				slog.Int("channelLen", req.RecordStream.ChannelLen()),
				slog.Float64("elapsedMinutes", time.Since(pullStart).Minutes()),
				slog.Bool("inTx", inTx),
				slog.Bool("overtime", overtime))
		}
		return nil
	}

	recordSourceEventLag := func(ctx context.Context, event *replication.BinlogEvent, receivedAt time.Time) {
		// GTID commit timestamps are precise transaction timestamps. Other binlog
		// events only have the common header timestamp, which is seconds-resolution
		// but lets older MySQL/MariaDB versions report source lag as well.
		timestampMicros := int64(event.Header.Timestamp) * int64(time.Second/time.Microsecond)
		switch ev := event.Event.(type) {
		case *replication.HeartbeatEvent:
			// A heartbeat means there is currently no source change event to lag behind.
			// Reset the gauge so a previously backlogged, now-idle pipe does not retain
			// the old source-lag value.
			otelManager.Metrics.SourceLagGauge.Record(ctx, 0)
			return
		case *replication.GTIDEvent:
			if ev.ImmediateCommitTimestamp > 0 {
				timestampMicros = int64(ev.ImmediateCommitTimestamp)
			}
		case *replication.GtidTaggedLogEvent:
			if ev.ImmediateCommitTimestamp > 0 {
				timestampMicros = int64(ev.ImmediateCommitTimestamp)
			}
		case *replication.MariadbGTIDEvent, *replication.QueryEvent, *replication.TableMapEvent,
			*replication.RowsEvent, *replication.RowsQueryEvent, *replication.IntVarEvent, *replication.XIDEvent,
			*replication.MariadbAnnotateRowsEvent, *replication.BeginLoadQueryEvent, *replication.ExecuteLoadQueryEvent:
		default:
			// Binlog file headers and rotations carry the file's creation or rotation time,
			// which is unrelated to any change, e.g. every stream starts with the current
			// file's FORMAT_DESCRIPTION_EVENT.
			return
		}

		if timestampMicros > 0 {
			// receipt time, so inner events of a compressed transaction don't add AddRecord backpressure to the lag
			otelManager.Metrics.SourceLagGauge.Record(ctx,
				receivedAt.Add(mysqlClockOffset).Sub(time.UnixMicro(timestampMicros)).Milliseconds())
		}
	}
	recordUnsupportedEvent := func(ctx context.Context, event *replication.BinlogEvent, prefix string) {
		otelManager.Metrics.UnsupportedBinlogEventCounter.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
			attribute.String(otel_metrics.BinlogEventTypeKey, fmt.Sprintf("%s_%d", prefix, int(event.Header.EventType))),
		)))
		if _, loaded := c.warnedUnsupportedEventTypes.LoadOrStore(event.Header.EventType, struct{}{}); !loaded {
			c.logger.Warn("unsupported binlog event", slog.Any("type", event.Header.EventType))
		}
	}

	// unlike gset, includes DDL transactions
	streamedGset := gset
	var binlogFile string

	advanceCheckpoint := func(evGSet mysql.GTIDSet, logPos uint32) {
		if gset != nil {
			gset = evGSet
			updatedOffset = gset.String()
			req.RecordStream.UpdateLatestCheckpointText(updatedOffset)
		} else if logPos > pos.Pos {
			pos.Pos = logPos
			updatedOffset = posToOffsetText(pos)
			req.RecordStream.UpdateLatestCheckpointText(updatedOffset)
		}
	}

	lastEventAt := time.Now()
	var mysqlParser *parser.Parser
	// table id -> "schema.table", maintained from TABLE_MAP_EVENTs
	tableIdToName := make(map[uint64]string)
	// When we ignore an out-of-pipe fragmented rows event, its continuation fragments carry no table
	// id; skip this many remaining PARTIAL_ROW_DATA_EVENTs before resolving table ids again.
	var partialRowSkipFragments uint32
	processEvent := func(event *replication.BinlogEvent) error {
		recordSourceEventLag(ctx, event, lastEventAt)

		switch ev := event.Event.(type) {
		case *replication.XIDEvent:
			advanceCheckpoint(ev.GSet, event.Header.LogPos)
			if ev.GSet != nil {
				streamedGset = ev.GSet
			}
			inTx = false
		case *replication.PreviousGTIDsEvent:
			if streamedGset != nil && !isMariaDb {
				if err := c.checkPreviousGTIDs(streamedGset, ev, binlogFile); err != nil {
					return err
				}
			}
		case *replication.RotateEvent:
			binlogFile = string(ev.NextLogName)
			if gset == nil && (event.Header.Timestamp != 0 || string(ev.NextLogName) != pos.Name) {
				pos.Name = string(ev.NextLogName)
				pos.Pos = uint32(ev.Position)
				updatedOffset = posToOffsetText(pos)
				req.RecordStream.UpdateLatestCheckpointText(updatedOffset)
				c.logger.Info("rotate", slog.String("name", pos.Name), slog.Uint64("pos", uint64(pos.Pos)))
			}
		case *replication.GenericEvent:
			switch event.Header.EventType {
			case replication.INCIDENT_EVENT:
				// INCIDENT_EVENT (LOST_EVENTS) - fail and require resync
				incident, message := parseIncidentEvent(ev.Data)
				c.logger.Error("[mysql] received binlog incident event, resync required",
					slog.Uint64("incident", uint64(incident)), slog.String("message", message))
				return exceptions.NewMySQLBinlogIncidentError(incident, message)
			case mariadbPartialRowDataEvent:
				if partialRowSkipFragments > 0 {
					// continuation fragments of an out-of-pipe group we already decided to ignore
					partialRowSkipFragments--
					break
				}
				tableID, totalFragments, ok := parsePartialRowEventTableID(ev.Data)
				// tableIdToName tracking relies on TABLE_MAP_EVENT and
				// PARTIAL_ROW_DATA_EVENT coming within the same batch, so no checkpoints in between
				// Server sends events in groups with the usual sequence of begin - table map - rows - gtid/commit
				// So as of committing this, the unresolvable path is not expected to be hit
				sourceTableName, known := tableIdToName[tableID]
				if !ok || !known {
					// couldn't recover/resolve the table, fail loudly
					c.logger.Error("[mysql] received unresolvable MariaDB partial row data event, resync required",
						slog.Uint64("eventType", uint64(mariadbPartialRowDataEvent)), slog.Bool("parsed", ok))
					return exceptions.NewMySQLUnsupportedPartialRowEventError(byte(mariadbPartialRowDataEvent), "", "")
				}
				if !tables.has(sourceTableName) {
					// table not in the pipe - ignore this fragment group and its continuation fragments
					if totalFragments > 1 {
						partialRowSkipFragments = totalFragments - 1
					}
					c.logger.Warn("[mysql] ignoring MariaDB partial row data event for table outside the pipe",
						slog.String("table", sourceTableName), slog.Uint64("totalFragments", uint64(totalFragments)))
					break
				}
				schemaName, tableName, _ := strings.Cut(sourceTableName, ".")
				c.logger.Error("[mysql] received MariaDB partial row data event, resync required",
					slog.Uint64("eventType", uint64(mariadbPartialRowDataEvent)), slog.String("table", sourceTableName))
				return exceptions.NewMySQLUnsupportedPartialRowEventError(byte(mariadbPartialRowDataEvent), schemaName, tableName)
			case replication.STOP_EVENT, replication.RAND_EVENT, replication.USER_VAR_EVENT,
				replication.IGNORABLE_EVENT, replication.MARIADB_START_ENCRYPTION_EVENT:
				// safe to ignore because validation requires binlog_format=ROW
			default:
				recordUnsupportedEvent(ctx, event, "Generic")
			}
		case *replication.QueryEvent:
			if ev.GSet != nil {
				streamedGset = ev.GSet
			}
			if !inTx && gset == nil && event.Header.LogPos > pos.Pos {
				pos.Pos = event.Header.LogPos
				updatedOffset = posToOffsetText(pos)
				req.RecordStream.UpdateLatestCheckpointText(updatedOffset)
			}
			if mysqlParser == nil {
				mysqlParser = parser.New()
			}
			setParserSQLModeFromStatusVars(mysqlParser, ev.StatusVars)
			stmts, warns, err := parseSQL(mysqlParser, ev.Query)
			if err != nil {
				if classifyUnparsedStatement(string(ev.Query), isMariaDb) == ddlKindIgnored {
					c.logger.Warn("skipping parse failure for non-replicated statement",
						slog.String("query", string(ev.Query)), slog.Any("error", err))
				} else {
					c.logger.Error("failed to parse QueryEvent", slog.String("query", string(ev.Query)), slog.Any("error", err))
					otelManager.Metrics.ParseSQLErrorsCounter.Add(ctx, 1)
				}
				break
			}
			if len(warns) > 0 {
				warnStrs := make([]string, len(warns))
				for i, w := range warns {
					warnStrs[i] = w.Error()
				}
				c.logger.Warn("processing QueryEvent with logged warnings", slog.Any("warns", warnStrs))
			}
			for _, stmt := range stmts {
				kind, alterStmt, renameStmt := classifyParsedStatement(stmt)
				switch kind {
				case ddlKindAlterTable:
					if err := c.processAlterTableQuery(
						ctx, catalogPool, otelManager, req, alterStmt,
						string(ev.Schema), binlogRowMetadataSupported, req.InternalVersion,
					); err != nil {
						return fmt.Errorf("failed to process ALTER TABLE query: %w", err)
					}
				case ddlKindRenameTable:
					c.processRenameTableQuery(ctx, otelManager, req, renameStmt, string(ev.Schema))
				case ddlKindCommit, ddlKindRollback:
					// Non-transactional engines (e.g. MyISAM) end a binlog group with a COMMIT/ROLLBACK
					advanceCheckpoint(ev.GSet, event.Header.LogPos)
					inTx = false
				case ddlKindIgnored:
				default:
					return fmt.Errorf("unknown stmt kind: %v", kind)
				}
			}
		case *replication.TableMapEvent:
			tableIdToName[ev.TableID] = qualifiedTableName(ev)
		case *replication.RowsEvent:
			sourceTableName := qualifiedTableName(ev.Table)
			if tables.has(sourceTableName) {
				destinationTableName := req.TableNameMapping[sourceTableName].Name
				exclusion := req.TableNameMapping[sourceTableName].Exclude
				columns := req.TableNameMapping[sourceTableName].Columns
				shouldWrapJSON := func(fd *protos.FieldDescription) bool {
					return shouldWrapNonObjectJSON(
						fd.Name, types.QValueKind(fd.Type), req.Flags, req.InternalVersion, nativeJSONEnabled, columns)
				}
				schema := req.TableNameSchemaMapping[destinationTableName]
				if isMariaDb {
					if err := checkTableMapForCompressedColumns(ev.Table); err != nil {
						return err
					}
				}
				// The issue is global, but only error if we see a table in the pipe
				// Otherwise users could be confused
				if binlogRowMetadataSupported && ev.Table.ColumnName == nil {
					e := exceptions.NewMySQLUnsupportedBinlogRowMetadataError(string(ev.Table.Schema), string(ev.Table.Table))
					c.logger.Error(e.Error())
					return e
				}
				eventSize := int64(len(event.RawData))
				otelManager.Metrics.FetchedBytesCounter.Add(ctx, eventSize)
				totalFetchedBytes.Add(eventSize)
				otelManager.Metrics.FetchedEventSizeHistogram.Record(ctx, eventSize)
				inTx = true
				enumMap := ev.Table.EnumStrValueMap()
				setMap := ev.Table.SetStrValueMap()

				// Build colIdx -> encoding directly from TABLE_MAP charset metadata.
				// This mirrors go-mysql's collation traversal without allocating its maps;
				// when all character columns are utf8/ascii/binary, the slice stays nil.
				colEncodings, err := c.tableMapColumnEncodings(ctx, ev.Table, enumMap, setMap, otelManager)
				if err != nil {
					return err
				}
				encFor := func(idx int) encoding.Encoding {
					if idx >= 0 && idx < len(colEncodings) {
						return colEncodings[idx]
					}
					return nil
				}

				// Process TABLE_MAP_EVENT schema to detect new columns
				var fields []*protos.FieldDescription
				if ev.Table.ColumnName != nil {
					var err error
					fields, err = c.processTableMapEventSchema(
						ctx, catalogPool, otelManager, req, ev.Table,
						sourceTableName, destinationTableName, schema, exclusion,
					)
					if err != nil {
						return err
					}
				}

				getFd := func(idx int) *protos.FieldDescription {
					if fields != nil {
						if idx < len(fields) {
							return fields[idx]
						}
						return nil
					}
					if idx < len(schema.Columns) {
						return schema.Columns[idx]
					}
					if !skewLossReported {
						skewLossReported = true
						c.logger.Warn("Column ordinal position out of range, ignoring", slog.Int("position", idx))
					}
					return nil
				}
				switch event.Header.EventType {
				case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2, replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
					for _, row := range ev.Rows {
						items := model.NewRecordItems(len(row))
						for idx, val := range row {
							fd := getFd(idx)
							if fd == nil {
								continue
							}
							val, err := QValueFromMysqlRowEvent(ev.Table, idx, enumMap[idx], setMap[idx],
								types.QValueKind(fd.Type), fd.TypeModifier, val, encFor(idx), c.logger, &coercionReported, shouldWrapJSON(fd))
							if err != nil {
								return err
							}
							items.AddColumn(fd.Name, val)
						}
						if sourceSchemaAsDestinationColumn {
							items.AddColumn("_peerdb_source_schema", types.QValueString{Val: string(ev.Table.Schema)})
						}

						if err := addRecord(ctx, &model.InsertRecord[model.RecordItems]{
							BaseRecord:           model.BaseRecord{CommitTimeNano: int64(event.Header.Timestamp) * 1e9},
							Items:                items,
							SourceTableName:      sourceTableName,
							DestinationTableName: destinationTableName,
						}); err != nil {
							return err
						}
					}
				case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
					for idx := 0; idx < len(ev.Rows); idx += 2 {
						var unchangedToastColumns map[string]struct{}
						if len(ev.SkippedColumns) > idx+1 {
							unchangedToastColumns = make(map[string]struct{}, len(ev.SkippedColumns[idx+1]))
							for _, skipped := range ev.SkippedColumns[idx+1] {
								unchangedToastColumns[schema.Columns[skipped].Name] = struct{}{}
							}
						}

						oldRow := ev.Rows[idx]
						oldItems := model.NewRecordItems(len(oldRow))
						for idx, val := range oldRow {
							fd := getFd(idx)
							if fd == nil {
								continue
							}
							val, err := QValueFromMysqlRowEvent(ev.Table, idx, enumMap[idx], setMap[idx],
								types.QValueKind(fd.Type), fd.TypeModifier, val, encFor(idx), c.logger, &coercionReported, shouldWrapJSON(fd))
							if err != nil {
								return err
							}
							oldItems.AddColumn(fd.Name, val)
						}
						newRow := ev.Rows[idx+1]
						newItems := model.NewRecordItems(len(newRow))
						for idx, val := range ev.Rows[idx+1] {
							fd := getFd(idx)
							if fd == nil {
								continue
							}
							val, err := QValueFromMysqlRowEvent(ev.Table, idx, enumMap[idx], setMap[idx],
								types.QValueKind(fd.Type), fd.TypeModifier, val, encFor(idx), c.logger, &coercionReported, shouldWrapJSON(fd))
							if err != nil {
								return err
							}
							newItems.AddColumn(fd.Name, val)
						}
						if sourceSchemaAsDestinationColumn {
							newItems.AddColumn("_peerdb_source_schema", types.QValueString{Val: string(ev.Table.Schema)})
						}

						if err := addRecord(ctx, &model.UpdateRecord[model.RecordItems]{
							BaseRecord:            model.BaseRecord{CommitTimeNano: int64(event.Header.Timestamp) * 1e9},
							OldItems:              oldItems,
							NewItems:              newItems,
							SourceTableName:       sourceTableName,
							DestinationTableName:  destinationTableName,
							UnchangedToastColumns: unchangedToastColumns,
						}); err != nil {
							return err
						}
					}
				case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2, replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
					for idx, row := range ev.Rows {
						var unchangedToastColumns map[string]struct{}
						if len(ev.SkippedColumns) > idx {
							unchangedToastColumns = make(map[string]struct{}, len(ev.SkippedColumns[idx]))
							for _, skipped := range ev.SkippedColumns[idx] {
								unchangedToastColumns[schema.Columns[skipped].Name] = struct{}{}
							}
						}

						items := model.NewRecordItems(len(row))
						for idx, val := range row {
							fd := getFd(idx)
							if fd == nil {
								continue
							}
							val, err := QValueFromMysqlRowEvent(ev.Table, idx, enumMap[idx], setMap[idx],
								types.QValueKind(fd.Type), fd.TypeModifier, val, encFor(idx), c.logger, &coercionReported, shouldWrapJSON(fd))
							if err != nil {
								return err
							}
							items.AddColumn(fd.Name, val)
						}
						if sourceSchemaAsDestinationColumn {
							items.AddColumn("_peerdb_source_schema", types.QValueString{Val: string(ev.Table.Schema)})
						}

						if err := addRecord(ctx, &model.DeleteRecord[model.RecordItems]{
							BaseRecord:            model.BaseRecord{CommitTimeNano: int64(event.Header.Timestamp) * 1e9},
							Items:                 items,
							SourceTableName:       sourceTableName,
							DestinationTableName:  destinationTableName,
							UnchangedToastColumns: unchangedToastColumns,
						}); err != nil {
							return err
						}
					}
				case replication.WRITE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv0:
					return fmt.Errorf("mysql v0 replication protocol not supported")
				case replication.PARTIAL_UPDATE_ROWS_EVENT:
					// Emitted only when binlog_row_value_options=PARTIAL_JSON is enabled at runtime.
					e := exceptions.NewMySQLUnsupportedBinlogRowValueOptionsError(string(ev.Table.Schema), string(ev.Table.Table))
					c.logger.Error(e.Error())
					return e
				default:
					recordUnsupportedEvent(ctx, event, "Rows")
				}
			}
			if event.Header.Timestamp > 0 {
				otelManager.Metrics.LatestConsumedLogEventGauge.Record(
					ctx,
					int64(event.Header.Timestamp),
				)
			}
		case *replication.FormatDescriptionEvent,
			*replication.HeartbeatEvent, *replication.RowsQueryEvent, *replication.IntVarEvent,
			*replication.BeginLoadQueryEvent, *replication.ExecuteLoadQueryEvent,
			*replication.MariadbAnnotateRowsEvent, *replication.MariadbBinlogCheckPointEvent,
			*replication.MariadbGTIDListEvent, *replication.MariadbGTIDEvent,
			*replication.GTIDEvent, *replication.GtidTaggedLogEvent:
			// benign events we intentionally don't process (binlog-file headers, heartbeats,
			// rows-query/SBR context, MariaDB GTID/annotate markers)
		default:
			recordUnsupportedEvent(ctx, event, "Untyped")
		}

		return nil
	}

	for inTx || (!overtime && recordCount < req.MaxBatchSize) {
		var event *replication.BinlogEvent
		// don't gamble on closed timeoutCtx.Done() being prioritized over event backlog channel
		err := timeoutCtx.Err()
		if err == nil {
			receiveStart := time.Now()
			event, err = mystream.GetEvent(timeoutCtx)
			otelManager.Metrics.CDCReceiveTimeCounter.Add(ctx, int64(time.Since(receiveStart)))
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				c.logger.Info("[mysql] PullRecords context canceled, stopping streaming", slog.Any("error", err))
				return ctxErr
			}

			if errors.Is(err, context.DeadlineExceeded) {
				if recordCount == 0 || inTx {
					if since := time.Since(lastEventAt); since > binlogStalenessThreshold {
						return exceptions.NewMySQLStaleConnectionError(since, c.binlogHeartbeatPeriod)
					}

					if recordCount == 0 {
						// progress offset while no records read to avoid falling behind when all tables inactive
						if updatedOffset != "" {
							c.logger.Info("[mysql] updating inactive offset", slog.Any("offset", updatedOffset))
							if err := c.SetLastOffset(ctx, req.FlowJobName, model.CdcCheckpoint{Text: updatedOffset}); err != nil {
								c.logger.Error("[mysql] failed to update offset, ignoring", slog.Any("error", err))
							} else {
								updatedOffset = ""
							}
						}
						resetTimeout(binlogStalenessThreshold)
					} else {
						c.logger.Info("[mysql] timeout reached, but still in transaction, waiting for inTx false",
							slog.Uint64("records", uint64(recordCount)),
							slog.Int64("bytes", totalFetchedBytes.Load()),
							slog.Int("channelLen", req.RecordStream.ChannelLen()),
							slog.Float64("elapsedMinutes", time.Since(pullStart).Minutes()))
						resetTimeout(time.Minute)
						overtime = true
					}

					continue
				}

				return nil
			}

			c.logger.Error("[mysql] PullRecords failed to get event", slog.Any("error", err))
			return exceptions.NewMySQLExecuteError(err)
		}

		lastEventAt = time.Now()
		processStart = lastEventAt

		otelManager.Metrics.AllFetchedBytesCounter.Add(ctx, int64(len(event.RawData)))

		switch ev := event.Event.(type) {
		case *replication.TransactionPayloadEvent:
			for _, inner := range ev.Events {
				err = processEvent(inner)
				if err != nil {
					return err
				}
			}
		default:
			err = processEvent(event)
			if err != nil {
				return err
			}
		}
		otelManager.Metrics.CDCProcessTimeCounter.Add(ctx, int64(time.Since(processStart)))
	}
	return nil
}

// Requested plus received GTIDs must cover every Previous_gtids the stream sends; otherwise the source skipped
// transactions and the checkpoint would carry a hole that makes every reconnect rescan old binlogs.
func (c *MySqlConnector) checkPreviousGTIDs(
	streamed mysql.GTIDSet, ev *replication.PreviousGTIDsEvent, binlogFile string,
) error {
	previous, err := mysql.ParseMysqlGTIDSet(ev.GTIDSets)
	if err != nil {
		return fmt.Errorf("failed to parse Previous_gtids %q of binlog %s: %w", ev.GTIDSets, binlogFile, err)
	}
	// go-mysql decodes tagged entries without their UUID, so the parsed set can't be trusted
	for _, tags := range *previous.(*mysql.MysqlGTIDSet) {
		for tag := range tags {
			if tag != (mysql.Tag{}) {
				c.logger.Warn("[mysql] Previous_gtids has tagged GTIDs, skipping GTID gap check",
					slog.String("binlogFile", binlogFile), slog.String("previousGTIDs", ev.GTIDSets))
				return nil
			}
		}
	}
	if !streamed.Contain(previous) {
		c.logger.Error("[mysql] binlog stream skipped transactions listed in Previous_gtids",
			slog.String("binlogFile", binlogFile),
			slog.String("previousGTIDs", ev.GTIDSets),
			slog.String("streamedGTIDs", streamed.String()))
		return exceptions.NewMySQLGTIDGapError(binlogFile, ev.GTIDSets, streamed.String())
	}
	return nil
}

// MariaDB COMPRESSED columns binlog as these wire types
// which go-mysql cannot decode.
const (
	mysqlColumnTypeBlobCompressed    = 140
	mysqlColumnTypeVarcharCompressed = 141
)

// pipeTables holds the "schema.table" names a pull replicates. go-mysql's decoder goroutines read it
// concurrently with processEvent, so it must not change once the syncer starts.
type pipeTables map[string]struct{}

func newPipeTables(req *model.PullRecordsRequest[model.RecordItems]) pipeTables {
	tables := make(pipeTables, len(req.TableNameMapping))
	for sourceTableName, mapping := range req.TableNameMapping {
		if req.TableNameSchemaMapping[mapping.Name] != nil {
			tables[sourceTableName] = struct{}{}
		}
	}
	return tables
}

func (t pipeTables) has(sourceTableName string) bool {
	_, ok := t[sourceTableName]
	return ok
}

func qualifiedTableName(table *replication.TableMapEvent) string {
	return string(table.Schema) + "." + string(table.Table)
}

// decodeRowsEvent overrides default RowsEvent Decode method.
// processEvent ignores rows of tables outside the pipe, so skip decoding them to save CPU.
func (t pipeTables) decodeRowsEvent(ev *replication.RowsEvent, data []byte) error {
	pos, err := ev.DecodeHeader(data)
	if err != nil {
		return err
	}
	if !t.has(qualifiedTableName(ev.Table)) {
		// Skip trying to decode events outside of the mirror in case they're malformed, and to save CPU
		return nil
	}

	err = ev.DecodeData(pos, data)
	if err != nil {
		// avoid checking for every row event
		if checkTableMapForCompressedColumns(ev.Table) != nil {
			return nil
		} else {
			return err
		}
	}

	return nil
}

func checkTableMapForCompressedColumns(ev *replication.TableMapEvent) error {
	var compressed []string
	for i, t := range ev.ColumnType {
		if t != mysqlColumnTypeVarcharCompressed && t != mysqlColumnTypeBlobCompressed {
			continue
		}
		name := fmt.Sprintf("column #%d", i)
		if i < len(ev.ColumnName) && len(ev.ColumnName[i]) > 0 {
			name = string(ev.ColumnName[i])
		}
		compressed = append(compressed, name)
	}
	if len(compressed) > 0 {
		return exceptions.NewMySQLUnsupportedCompressedColumnError(string(ev.Schema), string(ev.Table), compressed)
	}
	return nil
}

// defaultExprFromMysqlColumnOption renders a MySQL column DEFAULT as a SQL literal that
// destinations can splice into DDL verbatim.
func (c *MySqlConnector) defaultExprFromMysqlColumnOption(expr ast.ExprNode) (string, bool) {
	negate := false
	if unary, ok := expr.(*ast.UnaryOperationExpr); ok {
		switch unary.Op {
		case opcode.Minus:
			negate = true
		case opcode.Plus:
		default:
			return "", false
		}
		expr = unary.V
	}

	value, ok := expr.(ast.ValueExpr)
	if !ok {
		// CURRENT_TIMESTAMP, NOW(), UUID(), ... arrive as *ast.FuncCallExpr
		return "", false
	}

	var literal string
	switch v := value.GetValue().(type) {
	case int64:
		literal = strconv.FormatInt(v, 10)
	case uint64:
		literal = strconv.FormatUint(v, 10)
	case float64:
		literal = strconv.FormatFloat(v, 'g', -1, 64)
	case *tidbtypes.MyDecimal:
		literal = v.String()
	case string:
		if negate || strings.ContainsAny(v, "\\\t\n\r\x00") {
			return "", false
		}
		return "'" + strings.ReplaceAll(v, "'", "''") + "'", true
	case nil, tidbtypes.BinaryLiteral:
		// DEFAULT NULL and bit literals are deliberately not translated.
		return "", false
	default:
		typeName := fmt.Sprintf("%T", v)
		if _, loaded := c.warnedDdlDefaultTypes.LoadOrStore(typeName, struct{}{}); !loaded {
			c.logger.Warn("unexpected MySQL column default datum type; omitting default",
				slog.String("type", typeName))
		}
		return "", false
	}

	if negate {
		literal = "-" + literal
	}
	return literal, true
}

func (c *MySqlConnector) fieldDescriptionFromMysqlColumn(
	col *ast.ColumnDef, binlogRowMetadataSupported bool, mirrorVersion uint32,
) (*protos.FieldDescription, error) {
	if col.Tp == nil {
		return nil, fmt.Errorf("mysql column %s has no type", col.Name.OrigColName())
	}

	qkind, err := QkindFromMysqlColumnType(col.Tp.InfoSchemaStr(), binlogRowMetadataSupported, mirrorVersion)
	if err != nil {
		return nil, err
	}

	nullable := true
	var defaultExpr *string
	for _, option := range col.Options {
		switch option.Tp {
		case ast.ColumnOptionNotNull:
			nullable = false
		case ast.ColumnOptionDefaultValue:
			// Servers without binlog row metadata carry enums and sets as their ordinal or
			// bitmask, so the member name MySQL states as the default would not convert.
			if option.Expr != nil && qkind != types.QValueKindUint16Enum && qkind != types.QValueKindUint64Set {
				if literal, ok := c.defaultExprFromMysqlColumnOption(option.Expr); ok {
					defaultExpr = &literal
				}
			}
		}
	}

	typmod := int32(-1)
	if qkind == types.QValueKindNumeric {
		precision := col.Tp.GetFlen()
		scale := col.Tp.GetDecimal()
		// TiDB leaves bare DECIMAL aliases without flen/decimal; MySQL defaults them to DECIMAL(10,0).
		if precision < 0 {
			precision = 10
		}
		if scale < 0 {
			scale = 0
		}
		typmod = datatypes.MakeNumericTypmod(int32(precision), int32(scale))
	}

	return &protos.FieldDescription{
		Name:         col.Name.OrigColName(),
		Type:         string(qkind),
		TypeModifier: typmod,
		Nullable:     nullable,
		DefaultExpr:  defaultExpr,
	}, nil
}

func (c *MySqlConnector) processAlterTableQuery(ctx context.Context, catalogPool shared.CatalogPool,
	otelManager *otel_metrics.OtelManager,
	req *model.PullRecordsRequest[model.RecordItems], stmt *ast.AlterTableStmt, stmtSchema string,
	binlogRowMetadataSupported bool, mirrorVersion uint32,
) error {
	// if ALTER TABLE doesn't have database/schema name, use one attached to event
	var sourceSchemaName string
	if stmt.Table.Schema.String() != "" {
		sourceSchemaName = stmt.Table.Schema.String()
	} else {
		sourceSchemaName = stmtSchema
	}
	sourceTableName := sourceSchemaName + "." + stmt.Table.Name.String()

	destinationTableName := req.TableNameMapping[sourceTableName].Name
	if destinationTableName == "" {
		c.logger.Warn("table not found in mapping", slog.String("table", sourceTableName))
		return nil
	}
	currentSchema := req.TableNameSchemaMapping[destinationTableName]

	tableSchemaDelta := &protos.TableSchemaDelta{
		SrcTableName:    sourceTableName,
		DstTableName:    destinationTableName,
		AddedColumns:    nil,
		System:          protos.TypeSystem_Q,
		NullableEnabled: currentSchema != nil && currentSchema.NullableEnabled,
	}

	existingColTypes := make(map[string]string)
	if currentSchema != nil {
		for _, col := range currentSchema.Columns {
			existingColTypes[col.Name] = col.Type
		}
	}

	hasPositionShiftingDdlChanges := false

	for _, spec := range stmt.Specs {
		if spec.NewColumns != nil {
			// these are added columns
			for _, col := range spec.NewColumns {
				columnName := col.Name.OrigColName()
				if _, excluded := req.TableNameMapping[sourceTableName].Exclude[columnName]; excluded {
					c.logger.Warn("added column detected but not propagating because excluded",
						slog.String("columnName", columnName),
						slog.String("tableName", sourceTableName))
					continue
				}
				if col.Tp == nil {
					// ignore, can be plain ALTER TABLE ... ALTER COLUMN ... DEFAULT ...
					c.logger.Warn("ALTER TABLE with no column type detected, ignoring",
						slog.String("columnName", col.Name.String()),
						slog.String("tableName", sourceTableName))
					continue
				}

				fd, err := c.fieldDescriptionFromMysqlColumn(col, binlogRowMetadataSupported, mirrorVersion)
				if err != nil {
					return err
				}
				qkind := types.QValueKind(fd.Type)

				if oldType, exists := existingColTypes[col.Name.OrigColName()]; exists && oldType != string(qkind) {
					c.recordColumnTypeChange(ctx, otelManager,
						sourceTableName, col.Name.OrigColName(), types.QValueKind(oldType), qkind,
						otel_metrics.SourceEventTypeDDL)
				}

				if spec.Position != nil && spec.Position.Tp != ast.ColumnPositionNone {
					hasPositionShiftingDdlChanges = true
					c.logger.Warn("column added with position specifier (FIRST/AFTER)",
						slog.String("columnName", col.Name.String()),
						slog.String("tableName", sourceTableName))
				}

				tableSchemaDelta.AddedColumns = append(tableSchemaDelta.AddedColumns, fd)
				// current assumption is the columns will be ordered like this
				currentSchema.Columns = append(currentSchema.Columns, fd)
			}
		} else if spec.OldColumnName != nil {
			// this could be dropped or renamed column
			if spec.NewColumnName != nil {
				c.logger.Warn("renamed column detected but not propagating",
					slog.String("columnOldName", spec.OldColumnName.String()), slog.String("columnNewName", spec.NewColumnName.String()))
			} else {
				hasPositionShiftingDdlChanges = true
				c.logger.Warn("dropped column detected but not propagating", slog.String("columnName", spec.OldColumnName.String()))
			}
		}
	}

	// When a column is dropped, or added with a position specifier, columns in future
	// change events may have a different ordinal position, so we cannot reliably map
	// columns by ordinal position if binlog_row_metadata is not supported.
	if hasPositionShiftingDdlChanges && !binlogRowMetadataSupported {
		c.logger.Error("Position-shifting DDL detected on table without binlog_row_metadata support",
			slog.String("table", sourceTableName),
			slog.Bool("binlogRowMetadataSupported", binlogRowMetadataSupported))
		return exceptions.NewMySQLUnsupportedDDLError(sourceTableName)
	}

	if tableSchemaDelta.AddedColumns != nil {
		c.logger.Info("Column added detected",
			slog.String("table", destinationTableName), slog.Any("columns", tableSchemaDelta.AddedColumns))
		req.RecordStream.AddSchemaDelta(req.TableNameMapping, tableSchemaDelta)
		return monitoring.AuditSchemaDelta(ctx, catalogPool.Pool, req.FlowJobName, tableSchemaDelta)
	}
	return nil
}

// processRenameTableQuery detects online schema-migration tools (gh-ost,
// pt-online-schema-change, ...). These never issue an ALTER on the tracked
// table; instead they build a shadow/ghost copy with the new schema and
// atomically rename it into place, e.g.:
//
//	RENAME TABLE users TO _users_del, _users_gho TO users
//
// The resulting schema change surfaces to us only later, as row-event metadata
// (see processTableMapEventSchema). Here we just meter how often a tracked table
// is renamed-into, so we can gauge how prevalent these tools are
func (c *MySqlConnector) processRenameTableQuery(
	ctx context.Context,
	otelManager *otel_metrics.OtelManager,
	req *model.PullRecordsRequest[model.RecordItems],
	stmt *ast.RenameTableStmt,
	stmtSchema string,
) {
	for _, t2t := range stmt.TableToTables {
		if t2t.NewTable == nil || t2t.OldTable == nil {
			continue
		}

		// if the rename target has no schema, fall back to the one on the event
		newSchemaName := t2t.NewTable.Schema.String()
		if newSchemaName == "" {
			newSchemaName = stmtSchema
		}
		newTableName := newSchemaName + "." + t2t.NewTable.Name.String()

		// only care about renames that land on a table we are replicating
		if _, tracked := req.TableNameMapping[newTableName]; !tracked {
			continue
		}

		oldTableName := t2t.OldTable.Name.String()
		tool := classifyOnlineSchemaMigrationTool(oldTableName, t2t.NewTable.Name.String())

		c.logger.Info("table atomically renamed into a tracked table, likely an online schema migration",
			slog.String("table", newTableName),
			slog.String("renamedFrom", oldTableName),
			slog.String("tool", tool))

		otelManager.Metrics.OnlineSchemaMigrationsCounter.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
			attribute.String(otel_metrics.SourcePeerType, "mysql"),
			attribute.String(otel_metrics.OnlineSchemaMigrationTool, tool),
		)))
	}
}

// classifyOnlineSchemaMigrationTool guesses which online schema-change tool
// performed a rename, based on the shadow table's naming convention:
//   - gh-ost ghost table:                _<table>_gho
//   - pt-online-schema-change new table: _<table>_new
//
// Anything else that renames into a tracked table is bucketed as "other".
func classifyOnlineSchemaMigrationTool(oldTable, newTable string) string {
	switch oldTable {
	case "_" + newTable + "_gho":
		return OnlineSchemaMigrationToolGhOst
	case "_" + newTable + "_new":
		return OnlineSchemaMigrationToolPtOsc
	default:
		return OnlineSchemaMigrationToolOther
	}
}

func posToOffsetText(pos mysql.Position) string {
	return fmt.Sprintf("!f:%s,%x", pos.Name, pos.Pos)
}

// parseIncidentEvent extracts the incident number and human-readable message.
// Best-effort: returns a diagnostic message if the body is malformed.
func parseIncidentEvent(data []byte) (uint16, string) {
	if len(data) < 2 {
		return 0, fmt.Sprintf("(payload too short: len=%d, raw=0x%s)",
			len(data), hex.EncodeToString(data))
	}
	incident := binary.LittleEndian.Uint16(data[:2])
	if len(data) < 3 {
		return incident, fmt.Sprintf("(payload too short: len=%d, raw=0x%s)",
			len(data), hex.EncodeToString(data))
	}
	end := min(3+int(data[2]), len(data))
	return incident, string(data[3:end])
}

func (c *MySqlConnector) recordColumnTypeChange(ctx context.Context, otelManager *otel_metrics.OtelManager,
	table, column string, from, to types.QValueKind, eventType string,
) {
	key := fmt.Sprintf("%s.%s.%s.%s", table, column, from, to)
	if _, ok := c.warnedTypeChanges.LoadOrStore(key, struct{}{}); !ok {
		c.logger.Warn(
			"column type change detected, not propagating",
			slog.String("table", table),
			slog.String("column", column),
			slog.Any("from", from),
			slog.Any("to", to),
			slog.String("event", eventType),
		)
		otelManager.Metrics.ColumnTypeChangesCounter.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
			attribute.String(otel_metrics.TypeChangeFromKey, string(from)),
			attribute.String(otel_metrics.TypeChangeToKey, string(to)),
			attribute.String(otel_metrics.SourceEventTypeKey, eventType),
		)))
	}
}

// processTableMapEventSchema compares the TABLE_MAP_EVENT schema against the cached schema
// and returns a TableSchemaDelta if new columns are detected (e.g., after gh-ost migration).
// It also returns a slice mapping binlog column index to FieldDescription for efficient row processing.
func (c *MySqlConnector) processTableMapEventSchema(
	ctx context.Context,
	catalogPool shared.CatalogPool,
	otelManager *otel_metrics.OtelManager,
	req *model.PullRecordsRequest[model.RecordItems],
	tableMap *replication.TableMapEvent,
	sourceTableName string,
	destinationTableName string,
	schema *protos.TableSchema,
	exclusion map[string]struct{},
) ([]*protos.FieldDescription, error) {
	newFds := make([]*protos.FieldDescription, len(tableMap.ColumnName))

	// Build a set of existing column names for quick lookup
	existingCols := make(map[string]*protos.FieldDescription, len(schema.Columns))
	for _, col := range schema.Columns {
		existingCols[col.Name] = col
	}

	// Get metadata maps for type conversion
	unsignedMap := tableMap.UnsignedMap()
	collationMap := tableMap.CollationMap()

	var addedColumns []*protos.FieldDescription

	for idx, colNameBytes := range tableMap.ColumnName {
		colName := shared.UnsafeFastReadOnlyBytesToString(colNameBytes)
		if _, excluded := exclusion[colName]; excluded {
			continue
		}

		var charset uint16
		if collation, ok := collationMap[idx]; ok {
			charset = uint16(collation)
		}

		// TABLE_MAP_EVENT reports ENUM/SET columns with the generic MYSQL_TYPE_STRING type,
		// with the real type packed into the high byte of ColumnMeta; unpack it here so
		// qkindFromMysqlType sees MYSQL_TYPE_ENUM/MYSQL_TYPE_SET instead of falling through to
		// a plain string, which would lose the enum/set decoding for columns added mid-stream.
		mytype := tableMap.ColumnType[idx]
		if mytype == mysql.MYSQL_TYPE_STRING {
			if tableMap.IsEnumColumn(idx) {
				mytype = mysql.MYSQL_TYPE_ENUM
			} else if tableMap.IsSetColumn(idx) {
				mytype = mysql.MYSQL_TYPE_SET
			}
		}

		if fd, exists := existingCols[colName]; exists {
			newFds[idx] = fd

			if qkind, err := qkindFromMysqlType(
				mytype, unsignedMap[idx], charset, req.InternalVersion,
			); err == nil && shouldReportColumnTypeChange(types.QValueKind(fd.Type), qkind, c.config.Flavor) {
				c.recordColumnTypeChange(ctx, otelManager, sourceTableName, colName,
					types.QValueKind(fd.Type), qkind, otel_metrics.SourceEventTypeEventMetadata)
			}
		} else {
			// New column detected - get type from TABLE_MAP_EVENT
			qkind, err := qkindFromMysqlType(mytype, unsignedMap[idx], charset, req.InternalVersion)
			if err != nil {
				c.logger.Warn("Unknown MySQL type for new column, skipping",
					slog.String("table", sourceTableName),
					slog.String("column", colName),
					slog.Any("error", err))
				continue
			}

			// Get nullable info
			_, nullable := tableMap.Nullable(idx)

			// Extract precision/scale for DECIMAL types from ColumnMeta
			// ColumnMeta stores: high byte = precision, low byte = scale
			typmod := int32(-1)
			if (mytype == mysql.MYSQL_TYPE_DECIMAL || mytype == mysql.MYSQL_TYPE_NEWDECIMAL) &&
				idx < len(tableMap.ColumnMeta) {
				meta := tableMap.ColumnMeta[idx]
				precision := int32(meta >> 8)
				scale := int32(meta & 0xFF)
				typmod = datatypes.MakeNumericTypmod(precision, scale)
			}

			newFd := &protos.FieldDescription{
				Name:         colName,
				Type:         string(qkind),
				TypeModifier: typmod,
				Nullable:     nullable,
			}

			addedColumns = append(addedColumns, newFd)
			newFds[idx] = newFd

			c.logger.Info("Detected new column from TABLE_MAP_EVENT",
				slog.String("table", sourceTableName),
				slog.String("column", colName),
				slog.String("type", string(qkind)))
		}
	}

	// If new columns were detected, emit schema delta and update cached schema
	if len(addedColumns) > 0 {
		tableSchemaDelta := &protos.TableSchemaDelta{
			SrcTableName:    sourceTableName,
			DstTableName:    destinationTableName,
			AddedColumns:    addedColumns,
			System:          protos.TypeSystem_Q,
			NullableEnabled: schema.NullableEnabled,
		}

		c.logger.Info("Schema change detected from TABLE_MAP_EVENT",
			slog.String("table", destinationTableName),
			slog.Any("addedColumns", addedColumns))

		// Update cached schema
		schema.Columns = append(schema.Columns, addedColumns...)

		// Emit schema delta
		req.RecordStream.AddSchemaDelta(req.TableNameMapping, tableSchemaDelta)
		if err := monitoring.AuditSchemaDelta(ctx, catalogPool.Pool, req.FlowJobName, tableSchemaDelta); err != nil {
			return nil, err
		}
	}

	return newFds, nil
}
