//go:build tilt

package connmysql

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/testsuite"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	mysql_validation "github.com/PeerDB-io/peerdb/flow/pkg/mysql"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/concurrency"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func startBinlogStream(t *testing.T, ctx context.Context, c *MySqlConnector) *replication.BinlogStreamer {
	t.Helper()

	var syncer *binlogSyncer
	var stream *replication.BinlogStreamer
	if c.config.ReplicationMechanism == protos.MySqlReplicationMechanism_MYSQL_FILEPOS {
		pos, err := c.GetMasterPos(ctx)
		require.NoError(t, err)
		syncer, stream, _, _, err = c.startCdcStreamingFilePos(ctx, pos, nil, nil)
		require.NoError(t, err)
	} else {
		gset, err := c.GetMasterGTIDSet(ctx)
		require.NoError(t, err)
		syncer, stream, _, _, err = c.startCdcStreamingGtid(ctx, gset, nil, nil)
		require.NoError(t, err)
	}
	t.Cleanup(syncer.Close)
	return stream
}

func waitForQueryEventContaining(
	t *testing.T, ctx context.Context, stream *replication.BinlogStreamer, marker string,
) ([]byte, string) {
	t.Helper()

	streamCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		event, err := stream.GetEvent(streamCtx)
		require.NoError(t, err, "did not observe QueryEvent containing %q in the binlog", marker)
		if qe, ok := event.Event.(*replication.QueryEvent); ok && strings.Contains(string(qe.Query), marker) {
			// status vars alias into the event buffer, which go-mysql may reuse
			return slices.Clone(qe.StatusVars), string(qe.Query)
		}
	}
}

func TestANSIQuotesDDLParsedFromBinlog(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	dbName := testDBName("ansi_quotes_binlog")
	createTestDB(t, ctx, connector, dbName)
	_, err := connector.Execute(ctx, "CREATE TABLE `"+dbName+"`.`t` (id INT PRIMARY KEY)")
	require.NoError(t, err)

	stream := startBinlogStream(t, ctx, connector)

	// ANSI_QUOTES makes "..." an identifier quote, so the ALTER below only parses
	// when the mode is passed to the parser as well
	guid := uuid.NewString()
	_, err = connector.Execute(ctx, `SET SESSION sql_mode='ANSI_QUOTES'`)
	require.NoError(t, err)

	ddl := fmt.Sprintf(`/* %s */ ALTER TABLE "%s"."t" ADD COLUMN "c1" INT`, guid, dbName)
	_, err = connector.Execute(ctx, ddl)
	require.NoError(t, err)

	statusVars, query := waitForQueryEventContaining(t, ctx, stream, guid)

	// Validate extraction
	mode, ok := sqlModeFromStatusVars(statusVars)
	require.True(t, ok)
	require.NotZero(t, mode&uint64(tidbmysql.ModeANSIQuotes), "ANSI_QUOTES missing from binlog status vars")

	// Validate parsing
	mysqlParser := parser.New()
	setParserSQLModeFromStatusVars(mysqlParser, statusVars)
	stmts, _, err := mysqlParser.ParseSQL(query)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	require.IsType(t, &ast.AlterTableStmt{}, stmts[0])

	// Validate parsing fails without the mode
	_, _, err = parser.New().ParseSQL(query)
	require.Error(t, err)

	// Status vars with codes > 1 are written after sql_mode (code 1). Every
	// QueryEvent already carries catalog (2) and charset (4); force a few more -
	// auto_increment (3), time_zone (5), lc_time_names (7) - to confirm a fuller
	// status-var block still doesn't interfere with extracting sql_mode.
	_, err = connector.Execute(ctx,
		`SET SESSION auto_increment_increment=7, auto_increment_offset=3, time_zone='+05:00', lc_time_names='fr_FR'`)
	require.NoError(t, err)

	guid = uuid.NewString()
	ddl = fmt.Sprintf(`/* %s */ ALTER TABLE "%s"."t" ADD COLUMN "c2" INT`, guid, dbName)
	_, err = connector.Execute(ctx, ddl)
	require.NoError(t, err)

	statusVars, _ = waitForQueryEventContaining(t, ctx, stream, guid)

	mode, ok = sqlModeFromStatusVars(statusVars)
	require.True(t, ok)
	require.NotZero(t,
		mode&uint64(tidbmysql.ModeANSIQuotes),
		"ANSI_QUOTES missing from binlog status vars with extra status vars present",
	)
}

// TestConfiguredServerID verifies that an explicitly configured server_id is used for
// the binlog connection instead of the legacy random fallback: the source must list a replica
// registered with exactly that id.

func TestConfiguredServerID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	wantServerID := uint32(1987)
	connector.config.ServerId = &wantServerID

	// Establishing the stream sends COM_REGISTER_SLAVE with the configured server_id.
	// Ref: https://github.com/mysql/mysql-server/blob/6b6d3ed3d5c6591b446276184642d7d0504ecc86/include/my_command.h#L74
	startBinlogStream(t, ctx, connector)

	// The source's replica list can lag briefly after registration, so retry until it shows up.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		found, err := mysql_validation.HasReplicaWithServerId(
			connector.conn.Load(), wantServerID, connector.config.Flavor == protos.MySqlFlavor_MYSQL_MARIA, connector.logger)
		assert.NoError(c, err)
		assert.True(c, found, "source does not list a replica registered with server_id %d", wantServerID)
	}, 15*time.Second, time.Second)
}

func TestGetTableSchemaCaseSensitiveIdentifiers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	// make sure case-sensitive identifiers are supported server-side by the test db
	rs, err := connector.Execute(ctx, "SELECT @@lower_case_table_names")
	require.NoError(t, err)
	lctn, err := rs.GetInt(0, 0)
	require.NoError(t, err)
	require.Equal(t, int64(0), lctn)

	lowerDB := testDBName("cs")
	upperDB := testDBName("CS_IDS_TEST")
	createTestDB(t, ctx, connector, lowerDB)
	createTestDB(t, ctx, connector, upperDB)

	llTable := lowerDB + ".cs_t"
	luTable := lowerDB + ".CS_T"
	ulTable := upperDB + ".cs_t"
	uuTable := upperDB + ".CS_T"

	exec := func(sql string) {
		t.Helper()
		_, err := connector.Execute(ctx, sql)
		require.NoError(t, err)
	}

	assertSchema := func(schema *protos.TableSchema, pk []string, cols ...string) {
		t.Helper()
		require.NotNil(t, schema)
		require.Equal(t, pk, schema.PrimaryKeyColumns)
		require.Len(t, schema.Columns, len(cols))
		for i, name := range cols {
			require.Equal(t, name, schema.Columns[i].Name)
		}
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, ll TEXT)", llTable))
	exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, lu TEXT)", luTable))
	exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, ul TEXT)", ulTable))
	exec(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, uu TEXT)", uuTable))

	schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{
			{SourceTableIdentifier: llTable},
			{SourceTableIdentifier: luTable},
			{SourceTableIdentifier: ulTable},
			{SourceTableIdentifier: uuTable},
		})
	require.NoError(t, err)
	assertSchema(schemas[llTable], []string{"id"}, "id", "ll")
	assertSchema(schemas[luTable], []string{"id"}, "id", "lu")
	assertSchema(schemas[ulTable], []string{"id"}, "id", "ul")
	assertSchema(schemas[uuTable], []string{"id"}, "id", "uu")
}

func TestGetTableSchemaPrimaryKeyVariants(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	dbName := testDBName("pk_variants")
	createTestDB(t, ctx, connector, dbName)

	exec := func(sql string) {
		t.Helper()
		_, err := connector.Execute(ctx, sql)
		require.NoError(t, err)
	}

	assertSchema := func(schema *protos.TableSchema, pk []string, cols ...string) {
		t.Helper()
		require.NotNil(t, schema)
		if len(pk) == 0 {
			require.Empty(t, schema.PrimaryKeyColumns)
		} else {
			require.Equal(t, pk, schema.PrimaryKeyColumns)
		}
		require.Len(t, schema.Columns, len(cols))
		for i, name := range cols {
			require.Equal(t, name, schema.Columns[i].Name)
		}
	}

	compositeTable := dbName + ".composite_pk"
	noPKTable := dbName + ".no_pk"
	mixedCaseTable := dbName + ".mixed_case_pk"
	decimalDefaultsTable := dbName + ".decimal_defaults"

	// Composite PK whose key order (b, a) differs from column definition order (a, b, c),
	// exercising the seq_in_index sort.
	exec(fmt.Sprintf("CREATE TABLE %s (a INT, b INT, c INT, PRIMARY KEY (b, a))", compositeTable))
	// Table without a primary key, exercising the LEFT JOIN's NULL seq_in_index path.
	exec(fmt.Sprintf("CREATE TABLE %s (a INT, b TEXT)", noPKTable))
	// PK on a mixed-case column name, exercising the case-preserving column_name join.
	exec(fmt.Sprintf("CREATE TABLE %s (`MyId` INT PRIMARY KEY, val TEXT)", mixedCaseTable))
	// Bare DECIMAL defaults to DECIMAL(10,0) in MySQL/MariaDB; verify GetTableSchema preserves that typmod.
	exec(fmt.Sprintf("CREATE TABLE %s (bare DECIMAL, explicit DECIMAL(10,2))", decimalDefaultsTable))

	schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{
			{SourceTableIdentifier: compositeTable},
			{SourceTableIdentifier: noPKTable},
			{SourceTableIdentifier: mixedCaseTable},
			{SourceTableIdentifier: decimalDefaultsTable},
		})
	require.NoError(t, err)
	assertSchema(schemas[compositeTable], []string{"b", "a"}, "a", "b", "c")
	assertSchema(schemas[noPKTable], nil, "a", "b")
	assertSchema(schemas[mixedCaseTable], []string{"MyId"}, "MyId", "val")

	decimalSchema := schemas[decimalDefaultsTable]
	assertSchema(decimalSchema, nil, "bare", "explicit")
	require.Equal(t, string(types.QValueKindNumeric), decimalSchema.Columns[0].Type)
	require.Equal(t, datatypes.MakeNumericTypmod(10, 0), decimalSchema.Columns[0].TypeModifier)
	require.Equal(t, string(types.QValueKindNumeric), decimalSchema.Columns[1].Type)
	require.Equal(t, datatypes.MakeNumericTypmod(10, 2), decimalSchema.Columns[1].TypeModifier)
}

// recordingGauge keeps every recorded value.
type recordingGauge struct {
	metric.Int64Gauge
	mu     sync.Mutex
	values []int64
}

func (g *recordingGauge) Record(_ context.Context, value int64, _ ...metric.RecordOption) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.values = append(g.values, value)
}

func (g *recordingGauge) recorded() []int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.values)
}

// Every binlog stream starts with the current file's header events, which carry the file's
// creation time rather than a change's, so they must not be reported as source lag.
func TestSourceLagIgnoresBinlogFileHeaders(t *testing.T) {
	t.Parallel()
	// margin for other tests' slow statements, which are on the same binlog
	const binlogFileAge = 10 * time.Second

	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	dbName := testDBName("source_lag")
	createTestDB(t, ctx, connector, dbName)
	table := dbName + ".t"
	quotedTable := "`" + dbName + "`.`t`"
	_, err := connector.Execute(ctx, "CREATE TABLE "+quotedTable+" (id INT PRIMARY KEY)")
	require.NoError(t, err)
	schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: table}})
	require.NoError(t, err)

	_, err = connector.Execute(ctx, "FLUSH BINARY LOGS")
	require.NoError(t, err)
	time.Sleep(binlogFileAge)

	req, otelManager := setupCDCPullRecords(ctx, t, connector, "test_source_lag_binlog_headers")
	req.IdleTimeout = time.Second
	req.TableNameMapping = map[string]model.SourceTableMapping{table: {Name: table}}
	req.TableNameSchemaMapping = map[string]*protos.TableSchema{table: schemas[table]}
	sourceLag := &recordingGauge{}
	otelManager.Metrics.SourceLagGauge = sourceLag

	// PullRecords also queries through connector's connection
	writer := newTestConnector(t, ctx)
	pullDone := concurrency.NewLatch[error]()
	go func() {
		pullDone.Set(connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req))
	}()

	_, err = writer.Execute(ctx, "INSERT INTO "+quotedTable+" VALUES (1)")
	require.NoError(t, err)
	var records int
	for range req.RecordStream.GetRecords() {
		records++
	}
	require.NoError(t, pullDone.Wait())
	// the record comes after the file headers, so the stream has processed them
	require.Equal(t, 1, records)

	lags := sourceLag.recorded()
	require.NotEmpty(t, lags)
	for _, lag := range lags {
		require.Lessf(t, lag, binlogFileAge.Milliseconds(), "source lags %v include the binlog file's age", lags)
	}
}

// Without binlog_row_metadata, rows map to the schema by ordinal position, so an ALTER that
// changes an existing column must not move the columns added after it.
func TestAlterTableKeepsColumnPositions(t *testing.T) {
	t.Parallel()

	rowMetadataSupported, err := newTestConnector(t, t.Context()).IsBinlogRowMetadataSupported(t.Context())
	require.NoError(t, err)
	// names a column has in the records, depending on whether the server sends column names
	byNameOrPosition := func(byName string, byPosition string) string {
		if rowMetadataSupported {
			return byName
		}
		return byPosition
	}

	for _, tc := range []struct {
		name string
		// clauses of one ALTER TABLE statement each
		alters []string
		// columns the catalog has on top of the source's id and a
		alreadyAdded []string
		// names the values of the columns after id are replicated under, in source order
		wantColumns []string
	}{
		{
			name:        "modify_and_add_in_one_statement",
			alters:      []string{"MODIFY COLUMN a VARCHAR(100), ADD COLUMN b VARCHAR(10)"},
			wantColumns: []string{"a", "b"},
		},
		{
			name:        "modify_then_add",
			alters:      []string{"MODIFY COLUMN a VARCHAR(100)", "ADD COLUMN b VARCHAR(10)"},
			wantColumns: []string{"a", "b"},
		},
		{
			name:        "change_type_then_add",
			alters:      []string{"CHANGE COLUMN a a VARCHAR(100)", "ADD COLUMN b VARCHAR(10)"},
			wantColumns: []string{"a", "b"},
		},
		{
			name:        "rename_then_add",
			alters:      []string{"CHANGE COLUMN a a_new VARCHAR(10)", "ADD COLUMN b VARCHAR(10)"},
			wantColumns: []string{byNameOrPosition("a_new", "a"), "b"},
		},
		{
			name:        "modify_with_other_case_then_add",
			alters:      []string{"MODIFY COLUMN A VARCHAR(100)", "ADD COLUMN MixedCase VARCHAR(10)"},
			wantColumns: []string{byNameOrPosition("A", "a"), "MixedCase"},
		},
		{
			name:         "add_read_again_then_add",
			alters:       []string{"ADD COLUMN b VARCHAR(10)", "ADD COLUMN c VARCHAR(10)"},
			alreadyAdded: []string{"b"},
			wantColumns:  []string{"a", "b", "c"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			connector := newTestConnector(t, ctx)
			catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
			require.NoError(t, err)

			dbName := testDBName("alter_pos")
			createTestDB(t, ctx, connector, dbName)
			table := dbName + ".t"
			quotedTable := "`" + dbName + "`.`t`"
			_, err = connector.Execute(ctx, "CREATE TABLE "+quotedTable+" (id INT PRIMARY KEY, a VARCHAR(10))")
			require.NoError(t, err)
			schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
				[]*protos.TableMapping{{SourceTableIdentifier: table}})
			require.NoError(t, err)
			for _, name := range tc.alreadyAdded {
				schemas[table].Columns = append(schemas[table].Columns,
					&protos.FieldDescription{Name: name, Type: string(types.QValueKindString), TypeModifier: -1})
			}

			req, otelManager := setupCDCPullRecords(ctx, t, connector, dbName)
			req.IdleTimeout = time.Second
			req.InternalVersion = shared.InternalVersion_Latest
			req.TableNameMapping = map[string]model.SourceTableMapping{table: {Name: table}}
			req.TableNameSchemaMapping = map[string]*protos.TableSchema{table: schemas[table]}

			inserted := []string{"1"}
			for i := range tc.wantColumns {
				inserted = append(inserted, fmt.Sprintf("'v%d'", i+1))
			}
			for _, alter := range tc.alters {
				_, err = connector.Execute(ctx, "ALTER TABLE "+quotedTable+" "+alter)
				require.NoError(t, err)
			}
			for _, dml := range []string{
				"INSERT INTO " + quotedTable + " VALUES (" + strings.Join(inserted, ",") + ")",
				"UPDATE " + quotedTable + " SET id = 2",
				"DELETE FROM " + quotedTable,
			} {
				_, err = connector.Execute(ctx, dml)
				require.NoError(t, err)
			}

			pullDone := concurrency.NewLatch[error]()
			go func() {
				// PullRecords reads the activity's info to audit schema changes
				env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
				env.SetTestTimeout(time.Minute)
				pull := func(ctx context.Context) error {
					return connector.PullRecords(ctx, catalogPool, otelManager, req)
				}
				env.RegisterActivity(pull)
				_, err := env.ExecuteActivity(pull)
				pullDone.Set(err)
			}()
			var records []model.Record[model.RecordItems]
			for record := range req.RecordStream.GetRecords() {
				records = append(records, record)
			}
			require.NoError(t, pullDone.Wait())

			row := func(id int) string {
				values := map[string]any{"id": id}
				for i, name := range tc.wantColumns {
					values[name] = fmt.Sprintf("v%d", i+1)
				}
				expected, err := json.Marshal(values)
				require.NoError(t, err)
				return string(expected)
			}
			requireItems := func(expected string, items model.RecordItems) {
				t.Helper()
				actual, err := items.MarshalJSON()
				require.NoError(t, err)
				require.JSONEq(t, expected, string(actual))
			}
			require.Len(t, records, 3)
			require.IsType(t, &model.InsertRecord[model.RecordItems]{}, records[0])
			requireItems(row(1), records[0].(*model.InsertRecord[model.RecordItems]).Items)
			require.IsType(t, &model.UpdateRecord[model.RecordItems]{}, records[1])
			requireItems(row(1), records[1].(*model.UpdateRecord[model.RecordItems]).OldItems)
			requireItems(row(2), records[1].(*model.UpdateRecord[model.RecordItems]).NewItems)
			require.IsType(t, &model.DeleteRecord[model.RecordItems]{}, records[2])
			requireItems(row(2), records[2].(*model.DeleteRecord[model.RecordItems]).Items)
		})
	}
}
