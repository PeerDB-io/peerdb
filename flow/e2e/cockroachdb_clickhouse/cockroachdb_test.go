//go:build tilt

package cockroachdb_clickhouse

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/protobuf/proto"

	conncockroachdb "github.com/PeerDB-io/peerdb/flow/connectors/cockroachdb"
	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/e2eshared"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type CockroachDBSuite struct {
	t      *testing.T
	source *e2e.CockroachDBSource
	suffix string
}

func (s CockroachDBSuite) T() *testing.T {
	return s.t
}

func (s CockroachDBSuite) Suffix() string {
	return s.suffix
}

func (s CockroachDBSuite) Source() e2e.SuiteSource {
	return s.source
}

func (s CockroachDBSuite) Connector() *conncockroachdb.CockroachDBConnector {
	return s.source.CockroachDBConnector()
}

func (s CockroachDBSuite) Teardown(ctx context.Context) {
	s.source.Teardown(s.t, ctx, s.suffix)
}

func SetupCockroachDBSuite(t *testing.T) CockroachDBSuite {
	t.Helper()

	suffix := "crdb_" + strings.ToLower(common.RandomString(8))
	source, err := e2e.SetupCockroachDB(t, suffix)
	require.NoError(t, err, "failed to setup cockroachdb")

	return CockroachDBSuite{
		t:      t,
		source: source,
		suffix: suffix,
	}
}

func TestCockroachDBSuite(t *testing.T) {
	e2eshared.RunSuite(t, SetupCockroachDBSuite)
}

// crdbTypesExpectedQValueKinds is the expected QValueKind mapping for the test_types table,
// per crdbTypeToQValueKind in the cockroachdb connector
var crdbTypesExpectedQValueKinds = map[string]types.QValueKind{
	"id":            types.QValueKindInt64,
	"c_int8":        types.QValueKindInt64,
	"c_decimal":     types.QValueKindNumeric,
	"c_uuid":        types.QValueKindUUID,
	"c_jsonb":       types.QValueKindJSON,
	"c_timestamptz": types.QValueKindTimestampTZ,
	"c_bool":        types.QValueKindBoolean,
	"c_text_array":  types.QValueKindArrayString,
	"c_mood":        types.QValueKindEnum,
}

// setupCockroachDBTypesTable seeds a table covering interesting CockroachDB types,
// shared by schema introspection tests and QRep/CDC mirror tests
func setupCockroachDBTypesTable(s e2e.Suite, table string) {
	t := s.T()
	t.Helper()
	ctx := t.Context()
	schema := e2e.Schema(s)

	require.NoError(t, s.Source().Exec(ctx,
		fmt.Sprintf("CREATE TYPE %s.mood AS ENUM ('happy', 'sad', 'angry')", schema)))
	require.NoError(t, s.Source().Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (
		id INT8 PRIMARY KEY DEFAULT unique_rowid(),
		c_int8 INT8,
		c_decimal DECIMAL(20,5),
		c_uuid UUID,
		c_jsonb JSONB,
		c_timestamptz TIMESTAMPTZ,
		c_bool BOOL,
		c_text_array TEXT[],
		c_mood %s.mood
	)`, schema, table, schema)))
	require.NoError(t, s.Source().Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s.%s (c_int8, c_decimal, c_uuid, c_jsonb, c_timestamptz, c_bool, c_text_array, c_mood)
		VALUES (9223372036854775807, 123456789.54321, gen_random_uuid(), '{"key": "value"}',
			now(), true, ARRAY['one', 'two'], 'happy')`, schema, table)))
}

func TestCockroachDBRangefeedValidation(t *testing.T) {
	t.Parallel()
	suffix := "crdb_rf_" + strings.ToLower(common.RandomString(8))
	source, err := e2e.SetupCockroachDBWithConfig(t, suffix, e2e.CockroachDBTestContainerConfig(t))
	require.NoError(t, err)
	t.Cleanup(func() {
		source.Teardown(t, context.Background(), suffix)
	})
	ctx := t.Context()
	schema := "e2e_test_" + suffix

	require.NoError(t, source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s.rf_check (id INT8 PRIMARY KEY, v TEXT)", schema)))

	cdcConfig := &protos.FlowConnectionConfigsCore{
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      schema + ".rf_check",
			DestinationTableIdentifier: "rf_check",
		}},
	}

	snapshotOnly := proto.CloneOf(cdcConfig)
	snapshotOnly.DoInitialSnapshot = true
	snapshotOnly.InitialSnapshotOnly = true

	// CDC mirrors require kv.rangefeed.enabled on the cluster; snapshot-only
	// mirrors never open a changefeed and pass regardless
	require.NoError(t, source.Exec(ctx, "SET CLUSTER SETTING kv.rangefeed.enabled = false"))
	require.ErrorContains(t, source.CockroachDBConnector().ValidateMirrorSource(ctx, cdcConfig), "rangefeed")
	require.NoError(t, source.CockroachDBConnector().ValidateMirrorSource(ctx, snapshotOnly))
	require.NoError(t, source.Exec(ctx, "SET CLUSTER SETTING kv.rangefeed.enabled = true"))
	require.NoError(t, source.CockroachDBConnector().ValidateMirrorSource(ctx, cdcConfig))
}

func (s CockroachDBSuite) Test_GC_TTL_Validation() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s.gcttl_check (id INT8 PRIMARY KEY, v TEXT)", schema)))

	cfg := &protos.FlowConnectionConfigsCore{
		DoInitialSnapshot:   true,
		InitialSnapshotOnly: true,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      schema + ".gcttl_check",
			DestinationTableIdentifier: "gcttl_check",
		}},
	}

	// the default zone config (25 hours) is above the floor
	require.NoError(t, s.Connector().ValidateMirrorSource(ctx, cfg))

	// below the floor mirrors are rejected
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s.gcttl_check CONFIGURE ZONE USING gc.ttlseconds = 3600", schema)))
	err := s.Connector().ValidateMirrorSource(ctx, cfg)
	require.ErrorContains(t, err, "gc.ttlseconds")
	require.ErrorContains(t, err, "below the 86400 second (24 hour) minimum")

	// exactly at the floor passes again
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s.gcttl_check CONFIGURE ZONE USING gc.ttlseconds = 86400", schema)))
	require.NoError(t, s.Connector().ValidateMirrorSource(ctx, cfg))

	// the floor also guards CDC mirrors without an initial snapshot: a paused
	// mirror's resume cursor dies with the GC window just like snapshot reads
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s.gcttl_check CONFIGURE ZONE USING gc.ttlseconds = 3600", schema)))
	noSnapshot := proto.CloneOf(cfg)
	noSnapshot.DoInitialSnapshot = false
	noSnapshot.InitialSnapshotOnly = false
	require.ErrorContains(t, s.Connector().ValidateMirrorSource(ctx, noSnapshot),
		"below the 86400 second (24 hour) minimum")

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s.gcttl_check CONFIGURE ZONE DISCARD", schema)))
	require.NoError(t, s.Connector().ValidateMirrorSource(ctx, cfg))
}

func (s CockroachDBSuite) Test_GC_TTL_Validation_Partitions() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix

	// partition zone configs override the table level, so a low TTL on one
	// partition must fail validation even when the table itself is fine
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		`CREATE TABLE %s.gcttl_part (region TEXT, id INT8, v TEXT, PRIMARY KEY (region, id))
		PARTITION BY LIST (region) (
			PARTITION hot VALUES IN ('us-east'),
			PARTITION cold VALUES IN (DEFAULT)
		)`, schema)))

	cfg := &protos.FlowConnectionConfigsCore{
		DoInitialSnapshot:   true,
		InitialSnapshotOnly: true,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      schema + ".gcttl_part",
			DestinationTableIdentifier: "gcttl_part",
		}},
	}
	require.NoError(t, s.Connector().ValidateMirrorSource(ctx, cfg))

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER PARTITION cold OF TABLE %s.gcttl_part CONFIGURE ZONE USING gc.ttlseconds = 600", schema)))
	err := s.Connector().ValidateMirrorSource(ctx, cfg)
	require.ErrorContains(t, err, "below the 86400 second (24 hour) minimum")
	require.ErrorContains(t, err, "PARTITION cold OF TABLE")

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER PARTITION cold OF TABLE %s.gcttl_part CONFIGURE ZONE USING gc.ttlseconds = 86400", schema)))
	require.NoError(t, s.Connector().ValidateMirrorSource(ctx, cfg))
}

func (s CockroachDBSuite) Test_History_Retention_Protection() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix

	// the flow name is deliberately far longer than the ~69 characters at
	// which SHOW JOBS middle-truncates job descriptions: protect, extend and
	// release must keep working for names the truncated description can no
	// longer identify (they resolve jobs through crdb_internal.jobs, which
	// carries the full description)
	flowName := "hr_" + s.suffix + "_" + strings.Repeat("long_flow_name_", 6)
	require.GreaterOrEqual(t, len(flowName), 80)

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s.hr_check (id INT8 PRIMARY KEY, v TEXT)", schema)))

	cfConn, err := conncockroachdb.NewCockroachDBConnector(ctx, nil, proto.CloneOf(s.source.Config()))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, cfConn.Close())
	}()

	// v26.1+ restricts crdb_internal reads behind this session variable;
	// earlier versions either default it to allow or do not know it
	if _, err := s.source.AdminConn().Exec(ctx, "SET allow_unsafe_internals = on"); err != nil {
		t.Logf("could not set allow_unsafe_internals: %v", err)
	}
	countRunning := func() int {
		var count int
		require.NoError(t, s.source.AdminConn().QueryRow(ctx,
			"SELECT count(*) FROM crdb_internal.jobs WHERE job_type = 'HISTORY RETENTION'"+
				" AND status = 'running' AND right(description, length($1::text)) = $1::text",
			"peerdb initial load "+flowName).Scan(&count))
		return count
	}
	require.Equal(t, 0, countRunning())

	setupResult, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:       flowName,
		DoInitialSnapshot: true,
		TableNameMapping:  map[string]string{schema + ".hr_check": "hr_check"},
	})
	require.NoError(t, err)
	require.Equal(t, 1, countRunning(), "SetupReplication should protect the snapshot timestamp")

	var jobID int64
	require.NoError(t, s.source.AdminConn().QueryRow(ctx,
		"SELECT job_id FROM crdb_internal.jobs WHERE job_type = 'HISTORY RETENTION'"+
			" AND status = 'running' AND right(description, length($1::text)) = $1::text LIMIT 1",
		"peerdb initial load "+flowName).Scan(&jobID))

	// pin the premise: SHOW JOBS truncates this job's description, so a
	// suffix match against it cannot find the job (the historical bug made
	// extend and release silent no-ops for long flow names). If this ever
	// fails, SHOW JOBS stopped truncating and the crdb_internal.jobs
	// indirection is no longer load-bearing.
	var showJobsMatches int
	require.NoError(t, s.source.AdminConn().QueryRow(ctx,
		"SELECT count(*) FROM [SHOW JOBS] WHERE job_type = 'HISTORY RETENTION'"+
			" AND status = 'running' AND right(description, length($1::text)) = $1::text",
		"peerdb initial load "+flowName).Scan(&showJobsMatches))
	require.Equal(t, 0, showJobsMatches,
		"SHOW JOBS should truncate the description of a long flow name; the job must be found via crdb_internal.jobs instead")

	// the extension heartbeats the job: its expiry becomes heartbeat time +
	// expiration window. SHOW JOBS does not surface either, but the heartbeat
	// is visible in the job progress payload when running as an admin.
	readHeartbeat := func() (time.Time, bool) {
		if _, err := s.source.AdminConn().Exec(ctx, "SET allow_unsafe_internals = on"); err != nil {
			t.Logf("could not set allow_unsafe_internals: %v", err)
		}
		var heartbeat string
		if err := s.source.AdminConn().QueryRow(ctx,
			"SELECT COALESCE(crdb_internal.pb_to_json('cockroach.sql.jobs.jobspb.Progress', value)"+
				"->'HistoryRetentionProgress'->>'lastHeartbeatTime', '')"+
				" FROM system.job_info WHERE job_id = $1 AND info_key = 'legacy_progress'"+
				" ORDER BY written DESC LIMIT 1",
			jobID).Scan(&heartbeat); err != nil {
			t.Logf("job heartbeat not observable: %v", err)
			return time.Time{}, false
		}
		if heartbeat == "" {
			return time.Time{}, true
		}
		parsed, err := time.Parse(time.RFC3339Nano, heartbeat)
		require.NoError(t, err)
		return parsed, true
	}
	heartbeatBefore, beforeObservable := readHeartbeat()

	// a snapshot partition pull carrying the parent mirror name and the
	// captured HLC timestamp extends the protection
	pullConfig := &protos.QRepConfig{
		FlowJobName:      "clone_hr_check_" + s.suffix,
		ParentMirrorName: flowName,
		SnapshotName:     setupResult.SnapshotName,
		WatermarkTable:   schema + ".hr_check",
		Version:          shared.InternalVersion_Latest,
	}
	stream := model.NewQRecordStream(16)
	go func() {
		_, _, pullErr := cfConn.PullQRepRecords(ctx, shared.CatalogPool{}, nil, pullConfig, protos.DBType_CLICKHOUSE,
			&protos.QRepPartition{PartitionId: "hr_part", FullTablePartition: true}, stream)
		stream.Close(pullErr)
	}()
	_, err = stream.Schema()
	require.NoError(t, err)
	for range stream.Records {
	}
	require.NoError(t, stream.Err(), "partition pull with best-effort extension should succeed")
	require.Equal(t, 1, countRunning(), "the extension must leave the retention job running")

	if heartbeatAfter, afterObservable := readHeartbeat(); beforeObservable && afterObservable {
		require.False(t, heartbeatAfter.IsZero(), "the extension should have heartbeated the job")
		require.True(t, heartbeatAfter.After(heartbeatBefore),
			"the extension should move the job heartbeat (and with it the expiry) forward: before %s, after %s",
			heartbeatBefore, heartbeatAfter)
	}

	// the job is matched by mirror name: cleanup of another mirror must not
	// cancel this mirror's protection
	require.NoError(t, s.Connector().PullFlowCleanup(ctx, flowName+"_other"))
	require.Equal(t, 1, countRunning(), "cleanup of another mirror should leave the retention job alone")

	require.NoError(t, cfConn.PullFlowCleanup(ctx, flowName))
	require.Eventually(t, func() bool {
		return countRunning() == 0
	}, 30*time.Second, time.Second, "PullFlowCleanup should cancel the history retention job")
}

func (s CockroachDBSuite) Test_Peer_Creation_And_Validate() {
	t := s.t
	ctx := t.Context()

	peer := s.source.GeneratePeer(t)
	require.Equal(t, protos.DBType_COCKROACHDB, peer.Type)

	require.NoError(t, s.Connector().ConnectionActive(ctx), "cockroachdb connection should be active")
	require.NoError(t, s.Connector().ValidateCheck(ctx), "cockroachdb should pass version gate")
}

func (s CockroachDBSuite) Test_Version() {
	t := s.t
	ctx := t.Context()

	version, err := s.Connector().GetVersion(ctx)
	require.NoError(t, err)
	require.Contains(t, version, "CockroachDB", "version string should identify CockroachDB")

	major, err := s.Connector().GetMajorVersion(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, major, 22, "ValidateCheck requires version 22.1 or above")
}

func (s CockroachDBSuite) Test_Database_Variant() {
	t := s.t
	ctx := t.Context()

	variant, err := s.Connector().GetDatabaseVariant(ctx)
	require.NoError(t, err)
	require.Contains(t, []protos.DatabaseVariant{
		protos.DatabaseVariant_VARIANT_UNKNOWN,
		protos.DatabaseVariant_COCKROACHDB_CLOUD,
		protos.DatabaseVariant_COCKROACHDB_SERVERLESS,
	}, variant)
}

func (s CockroachDBSuite) Test_Schema_Introspection() {
	t := s.t
	ctx := t.Context()

	srcTable := "test_types"
	setupCockroachDBTypesTable(s, srcTable)

	schemasResp, err := s.Connector().GetSchemas(ctx)
	require.NoError(t, err)
	require.Contains(t, schemasResp.Schemas, e2e.Schema(s))

	tablesResp, err := s.Connector().GetTablesInSchema(ctx, e2e.Schema(s), false)
	require.NoError(t, err)
	tableNames := make([]string, 0, len(tablesResp.Tables))
	for _, table := range tablesResp.Tables {
		// bare names (the UI schema-qualifies them) and always mirrorable
		require.True(t, table.CanMirror, "table %s should be mirrorable", table.TableName)
		require.NotContains(t, table.TableName, ".")
		tableNames = append(tableNames, table.TableName)
	}
	require.Contains(t, tableNames, srcTable)

	allTablesResp, err := s.Connector().GetAllTables(ctx)
	require.NoError(t, err)
	require.Contains(t, allTablesResp.Tables, e2e.AttachSchema(s, srcTable))

	columnsResp, err := s.Connector().GetColumns(ctx, shared.InternalVersion_Latest, e2e.Schema(s), srcTable)
	require.NoError(t, err)
	require.Len(t, columnsResp.Columns, len(crdbTypesExpectedQValueKinds))
	for _, col := range columnsResp.Columns {
		require.Contains(t, crdbTypesExpectedQValueKinds, col.Name)
		require.NotEmpty(t, col.Type, "column %s should have a type", col.Name)
	}
}

func (s CockroachDBSuite) Test_Table_Schema_QValue_Kinds() {
	t := s.t
	ctx := t.Context()

	srcTable := "test_types_qvalue"
	setupCockroachDBTypesTable(s, srcTable)

	tableMappings := []*protos.TableMapping{{
		SourceTableIdentifier:      e2e.AttachSchema(s, srcTable),
		DestinationTableIdentifier: srcTable + "_dst",
	}}

	schemas, err := s.Connector().GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q, tableMappings)
	require.NoError(t, err)
	require.Len(t, schemas, 1)

	tableSchema := schemas[e2e.AttachSchema(s, srcTable)]
	require.NotNil(t, tableSchema)
	require.Equal(t, protos.TypeSystem_Q, tableSchema.System)
	require.Equal(t, []string{"id"}, tableSchema.PrimaryKeyColumns)

	columnKinds := make(map[string]types.QValueKind, len(tableSchema.Columns))
	for _, col := range tableSchema.Columns {
		columnKinds[col.Name] = types.QValueKind(col.Type)
	}
	require.Len(t, columnKinds, len(crdbTypesExpectedQValueKinds))
	for colName, expectedKind := range crdbTypesExpectedQValueKinds {
		actualKind, exists := columnKinds[colName]
		require.True(t, exists, "column %s should exist", colName)
		require.Equal(t, expectedKind, actualKind, "column %s should map to %s", colName, expectedKind)
	}

	nullable := make(map[string]bool, len(tableSchema.Columns))
	for _, col := range tableSchema.Columns {
		nullable[col.Name] = col.Nullable
	}
	require.False(t, nullable["id"], "primary key should not be nullable")
	require.True(t, nullable["c_int8"], "c_int8 should be nullable")
	require.False(t, tableSchema.NullableEnabled, "NullableEnabled should be off by default")

	nullableSchemas, err := s.Connector().GetTableSchema(ctx, map[string]string{"PEERDB_NULLABLE": "true"},
		shared.InternalVersion_Latest, protos.TypeSystem_Q, tableMappings)
	require.NoError(t, err)
	require.True(t, nullableSchemas[e2e.AttachSchema(s, srcTable)].NullableEnabled,
		"PEERDB_NULLABLE should propagate to the table schema")
}

func (s CockroachDBSuite) Test_Decimal_Type_Modifiers() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	table := "decimal_typmods"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (
		id INT8 PRIMARY KEY,
		d_full DECIMAL(10,2),
		d_precision_only DECIMAL(10),
		d_bare DECIMAL
	)`, schema, table)))

	schemas, err := s.Connector().GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: schema + "." + table}})
	require.NoError(t, err)

	typmods := make(map[string]int32, len(schemas[schema+"."+table].Columns))
	for _, col := range schemas[schema+"."+table].Columns {
		typmods[col.Name] = col.TypeModifier
	}
	// DECIMAL(p) means DECIMAL(p,0) and the server reports scale 0 for it, so
	// precision only declarations keep their typmod on the way to destinations
	require.Equal(t, datatypes.MakeNumericTypmod(10, 2), typmods["d_full"])
	require.Equal(t, datatypes.MakeNumericTypmod(10, 0), typmods["d_precision_only"])
	require.Equal(t, int32(-1), typmods["d_bare"], "unbounded DECIMAL should stay -1")
}

func (s CockroachDBSuite) Test_Generated_Columns_Introspection() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	table := "gen_cols"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (
		id INT8 PRIMARY KEY,
		a INT8,
		stored_col INT8 AS (a * 2) STORED,
		virt_col INT8 AS (a * 3) VIRTUAL
	)`, schema, table)))

	// virtual computed columns are omitted by changefeeds, so introspection
	// must exclude them; stored computed columns are emitted and stay
	schemas, err := s.Connector().GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: schema + "." + table}})
	require.NoError(t, err)
	names := make([]string, 0, len(schemas[schema+"."+table].Columns))
	for _, col := range schemas[schema+"."+table].Columns {
		names = append(names, col.Name)
	}
	require.ElementsMatch(t, []string{"id", "a", "stored_col"}, names)

	columnsResp, err := s.Connector().GetColumns(ctx, shared.InternalVersion_Latest, schema, table)
	require.NoError(t, err)
	colNames := make([]string, 0, len(columnsResp.Columns))
	for _, col := range columnsResp.Columns {
		colNames = append(colNames, col.Name)
	}
	require.ElementsMatch(t, []string{"id", "a", "stored_col"}, colNames)
}

// newCrdbCdcOtelManager builds an OtelManager backed by a manual reader with
// every metric instrument PullRecords records to.
func newCrdbCdcOtelManager(t *testing.T) *otel_metrics.OtelManager {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	om := &otel_metrics.OtelManager{
		MetricsProvider:    provider,
		Meter:              provider.Meter("crdb_e2e"),
		Float64GaugesCache: make(map[string]metric.Float64Gauge),
		Int64GaugesCache:   make(map[string]metric.Int64Gauge),
		Int64CountersCache: make(map[string]metric.Int64Counter),
	}
	var err error
	om.Metrics.CockroachDBResolvedLagGauge, err = om.GetOrInitFloat64Gauge(
		otel_metrics.BuildMetricName(otel_metrics.CockroachDBResolvedLagGaugeName))
	require.NoError(t, err)
	om.Metrics.CockroachDBRecordsReceivedCounter, err = om.GetOrInitInt64Counter(
		otel_metrics.BuildMetricName(otel_metrics.CockroachDBRecordsReceivedName))
	require.NoError(t, err)
	om.Metrics.LatestConsumedLogEventGauge, err = om.GetOrInitInt64Gauge(
		otel_metrics.BuildMetricName(otel_metrics.LatestConsumedLogEventGaugeName))
	require.NoError(t, err)
	om.Metrics.SourceLagGauge, err = om.GetOrInitInt64Gauge(
		otel_metrics.BuildMetricName(otel_metrics.SourceLagGaugeName))
	require.NoError(t, err)
	om.Metrics.FetchedBytesCounter, err = om.GetOrInitInt64Counter(
		otel_metrics.BuildMetricName(otel_metrics.FetchedBytesCounterName))
	require.NoError(t, err)
	om.Metrics.AllFetchedBytesCounter, err = om.GetOrInitInt64Counter(
		otel_metrics.BuildMetricName(otel_metrics.AllFetchedBytesCounterName))
	require.NoError(t, err)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return om
}

// changefeedConnector builds a dedicated connector for a CDC test, so its
// changefeed sessions and cleanup never interfere with the suite's shared
// connector.
func (s CockroachDBSuite) changefeedConnector(t *testing.T) *conncockroachdb.CockroachDBConnector {
	t.Helper()
	cfConn, err := conncockroachdb.NewCockroachDBConnector(t.Context(), nil, proto.CloneOf(s.source.Config()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cfConn.Close()) })
	return cfConn
}

// pullOneBatch runs one PullRecords call and drains its stream.
func pullOneBatch(
	t *testing.T,
	ctx context.Context,
	conn *conncockroachdb.CockroachDBConnector,
	req *model.PullRecordsRequest[model.RecordItems],
) ([]model.Record[model.RecordItems], model.CdcCheckpoint, error) {
	t.Helper()
	stream := model.NewCDCStream[model.RecordItems](1024)
	req.RecordStream = stream
	om := newCrdbCdcOtelManager(t)
	var records []model.Record[model.RecordItems]
	pullErr := make(chan error, 1)
	go func() {
		pullErr <- conn.PullRecords(ctx, shared.CatalogPool{}, om, req)
	}()
	for record := range stream.GetRecords() {
		records = append(records, record)
	}
	return records, stream.GetLastCheckpoint(), <-pullErr
}

// pullUntil runs PullRecords batches, each resuming from the previous batch's
// checkpoint, until done accepts the accumulated records. A batch ends at the
// first resolved timestamp past its idle deadline, which can cover only a
// prefix of the pending events, so one batch is not guaranteed to hold them all.
func pullUntil(
	t *testing.T,
	ctx context.Context,
	conn *conncockroachdb.CockroachDBConnector,
	makeRequest func(model.CdcCheckpoint) *model.PullRecordsRequest[model.RecordItems],
	offset model.CdcCheckpoint,
	done func([]model.Record[model.RecordItems]) bool,
) ([]model.Record[model.RecordItems], model.CdcCheckpoint) {
	t.Helper()
	var records []model.Record[model.RecordItems]
	for range 5 {
		batch, checkpoint, err := pullOneBatch(t, ctx, conn, makeRequest(offset))
		require.NoError(t, err)
		records = append(records, batch...)
		offset = checkpoint
		if done(records) {
			return records, offset
		}
	}
	t.Fatalf("expected events did not arrive within 5 batches, got %d records", len(records))
	return nil, model.CdcCheckpoint{}
}

func (s CockroachDBSuite) Test_CDC_Live_PullRecords() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdclive_" + s.suffix

	plainSrc := schema + ".cdc_rows"
	// PeerDB table identifiers are raw dotted names without SQL quoting;
	// only the SQL statements below quote the mixed-case name
	mixedSrc := schema + ".CdC Mixed"
	mixedSQL := schema + `."CdC Mixed"`
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT, ip INET, g GEOGRAPHY, tm TIME)", plainSrc)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", mixedSQL)))

	cfConn := s.changefeedConnector(t)
	_, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName: flowName,
		TableNameMapping: map[string]string{
			plainSrc: "cdc_rows_dst",
			mixedSrc: "cdc_mixed_dst",
		},
	})
	require.NoError(t, err)
	lastOffset, err := cfConn.GetLastOffset(ctx, flowName)
	require.NoError(t, err)
	require.NotEmpty(t, lastOffset.Text, "SetupReplication must seed the changefeed cursor")

	// all three operation types, plus rows in a mixed-case quoted table to
	// prove live full_table_name routing (emitted names are unquoted)
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s VALUES (1, 'a', '192.168.1.5', 'POINT(-74 40.7)', '24:00:00'),
			(2, 'b', '10.0.0.0/24', NULL, '12:30:00'), (3, 'c', NULL, NULL, NULL)`, plainSrc)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("UPDATE %s SET v = 'b2' WHERE id = 2", plainSrc)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = 3", plainSrc)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (10, 'mixed')", mixedSQL)))

	tableMappings := []*protos.TableMapping{
		{SourceTableIdentifier: plainSrc, DestinationTableIdentifier: "cdc_rows_dst"},
		{SourceTableIdentifier: mixedSrc, DestinationTableIdentifier: "cdc_mixed_dst"},
	}
	schemas, err := cfConn.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q, tableMappings)
	require.NoError(t, err)

	makeRequest := func(offset model.CdcCheckpoint) *model.PullRecordsRequest[model.RecordItems] {
		return &model.PullRecordsRequest[model.RecordItems]{
			FlowJobName: flowName,
			TableNameMapping: map[string]model.SourceTableMapping{
				plainSrc: model.NewSourceTableMapping("cdc_rows_dst", nil),
				mixedSrc: model.NewSourceTableMapping("cdc_mixed_dst", nil),
			},
			TableNameSchemaMapping: map[string]*protos.TableSchema{
				"cdc_rows_dst":  schemas[plainSrc],
				"cdc_mixed_dst": schemas[mixedSrc],
			},
			LastOffset:      offset,
			MaxBatchSize:    1000,
			InternalVersion: shared.InternalVersion_Latest,
			IdleTimeout:     5 * time.Second,
		}
	}

	// the connector passes duplicates through (at-least-once delivery, e.g.
	// after a mid-batch reconnect while a parallel test flips rangefeeds), so
	// events are asserted as a set: every expected event arrives, nothing
	// unexpected does, and duplicates of expected events are tolerated
	type cdcEvent struct {
		dst  string
		id   int64
		kind string
	}
	recordEvent := func(record model.Record[model.RecordItems]) cdcEvent {
		switch typed := record.(type) {
		case *model.InsertRecord[model.RecordItems]:
			return cdcEvent{typed.DestinationTableName, typed.Items.GetColumnValue("id").(types.QValueInt64).Val, "insert"}
		case *model.UpdateRecord[model.RecordItems]:
			return cdcEvent{typed.DestinationTableName, typed.NewItems.GetColumnValue("id").(types.QValueInt64).Val, "update"}
		case *model.DeleteRecord[model.RecordItems]:
			return cdcEvent{typed.DestinationTableName, typed.Items.GetColumnValue("id").(types.QValueInt64).Val, "delete"}
		default:
			t.Fatalf("unexpected record type %T", record)
			return cdcEvent{}
		}
	}
	expectedEvents := []cdcEvent{
		{"cdc_rows_dst", 1, "insert"},
		{"cdc_rows_dst", 2, "insert"},
		{"cdc_rows_dst", 3, "insert"},
		{"cdc_rows_dst", 2, "update"},
		{"cdc_rows_dst", 3, "delete"},
		{"cdc_mixed_dst", 10, "insert"},
	}
	countEvents := func(records []model.Record[model.RecordItems]) map[cdcEvent]int {
		seen := map[cdcEvent]int{}
		for _, record := range records {
			seen[recordEvent(record)]++
		}
		return seen
	}
	hasEvents := func(want ...cdcEvent) func([]model.Record[model.RecordItems]) bool {
		return func(records []model.Record[model.RecordItems]) bool {
			seen := countEvents(records)
			for _, event := range want {
				if seen[event] == 0 {
					return false
				}
			}
			return true
		}
	}

	records, checkpoint := pullUntil(t, ctx, cfConn, makeRequest, lastOffset, hasEvents(expectedEvents...))
	seen := countEvents(records)
	for _, record := range records {
		event := recordEvent(record)
		switch typed := record.(type) {
		case *model.InsertRecord[model.RecordItems]:
			if event == (cdcEvent{"cdc_rows_dst", 1, "insert"}) {
				require.Equal(t, types.QValueINET{Val: "192.168.1.5"}, typed.Items.GetColumnValue("ip"),
					"CDC INET must use the bare host form the snapshot path also produces")
				require.Equal(t, types.QValueGeography{Val: "SRID=4326;POINT (-74 40.7)"}, typed.Items.GetColumnValue("g"),
					"CDC geography must carry the default SRID like the snapshot path")
				require.Equal(t, types.QValueTime{Val: 23*time.Hour + 59*time.Minute + 59*time.Second + 999999*time.Microsecond},
					typed.Items.GetColumnValue("tm"), "TIME 24:00:00 must clamp like the snapshot path")
			}
		case *model.UpdateRecord[model.RecordItems]:
			require.Equal(t, types.QValueString{Val: "b2"}, typed.NewItems.GetColumnValue("v"))
		}
	}
	for _, want := range expectedEvents {
		require.GreaterOrEqual(t, seen[want], 1, "expected event %v must arrive at least once", want)
	}
	for got := range seen {
		require.Contains(t, expectedEvents, got, "only expected events may arrive")
	}
	require.GreaterOrEqual(t, seen[cdcEvent{"cdc_mixed_dst", 10, "insert"}], 1,
		"mixed-case quoted table must route through live full_table_name")

	require.NotEmpty(t, checkpoint.Text)
	require.NotEqual(t, lastOffset.Text, checkpoint.Text, "checkpoint must advance past the pulled records")
	require.Greater(t, checkpoint.ID, lastOffset.ID)

	// resume from the persisted checkpoint: every row written after it must
	// arrive, and nothing outside the expected set may show up. Rows from the
	// first batch's tail may be re-delivered (at-least-once behavior on batch
	// boundaries and reconnects; destinations converge), but nothing may be
	// lost.
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (4, 'd', NULL, NULL, NULL)", plainSrc)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (11, 'mixed2')", mixedSQL)))

	records2, checkpoint2 := pullUntil(t, ctx, cfConn, makeRequest, checkpoint,
		hasEvents(cdcEvent{"cdc_rows_dst", 4, "insert"}, cdcEvent{"cdc_mixed_dst", 11, "insert"}))
	newRows := map[string]int{}
	for _, record := range records2 {
		dst := record.GetDestinationTableName()
		var id int64
		switch typed := record.(type) {
		case *model.InsertRecord[model.RecordItems]:
			id = typed.Items.GetColumnValue("id").(types.QValueInt64).Val
		case *model.UpdateRecord[model.RecordItems]:
			id = typed.NewItems.GetColumnValue("id").(types.QValueInt64).Val
		case *model.DeleteRecord[model.RecordItems]:
			id = typed.Items.GetColumnValue("id").(types.QValueInt64).Val
		}
		switch {
		case dst == "cdc_rows_dst" && id == 4, dst == "cdc_mixed_dst" && id == 11:
			newRows[fmt.Sprintf("%s/%d", dst, id)]++
		case dst == "cdc_rows_dst" && (id == 1 || id == 2 || id == 3),
			dst == "cdc_mixed_dst" && id == 10:
			// tail replay from the first batch, acceptable at-least-once
		default:
			t.Fatalf("unexpected record in resumed batch: table %s id %d", dst, id)
		}
	}
	require.GreaterOrEqual(t, newRows["cdc_rows_dst/4"], 1,
		"rows written after the checkpoint must not be lost")
	require.GreaterOrEqual(t, newRows["cdc_mixed_dst/11"], 1,
		"rows written after the checkpoint must not be lost")
	require.Greater(t, checkpoint2.ID, checkpoint.ID)
}

// Test_CDC_Exactly_Once_Across_Batches pins the resolved-timestamp buffering
// behavior: records are emitted only once a resolved timestamp covers them and
// the checkpoint advances to that same value, so consecutive batches must not
// re-deliver events on the happy path. A force-emit (buffer cap or a stalled
// resolved stream) intentionally breaks this and logs a loud warning; if this
// test ever flakes with a duplicate, check the pull logs for that warning
// before suspecting the buffering logic.
func (s CockroachDBSuite) Test_CDC_Exactly_Once_Across_Batches() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdcexact_" + s.suffix
	src := schema + ".cdc_exact"
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", src)))

	cfConn := s.changefeedConnector(t)
	_, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:      flowName,
		TableNameMapping: map[string]string{src: "cdc_exact_dst"},
	})
	require.NoError(t, err)
	lastOffset, err := cfConn.GetLastOffset(ctx, flowName)
	require.NoError(t, err)

	tableMappings := []*protos.TableMapping{
		{SourceTableIdentifier: src, DestinationTableIdentifier: "cdc_exact_dst"},
	}
	schemas, err := cfConn.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q, tableMappings)
	require.NoError(t, err)
	makeRequest := func(offset model.CdcCheckpoint) *model.PullRecordsRequest[model.RecordItems] {
		return &model.PullRecordsRequest[model.RecordItems]{
			FlowJobName:            flowName,
			TableNameMapping:       map[string]model.SourceTableMapping{src: model.NewSourceTableMapping("cdc_exact_dst", nil)},
			TableNameSchemaMapping: map[string]*protos.TableSchema{"cdc_exact_dst": schemas[src]},
			LastOffset:             offset,
			MaxBatchSize:           1000,
			InternalVersion:        shared.InternalVersion_Latest,
			IdleTimeout:            10 * time.Second,
		}
	}

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s SELECT i, 'v' || i::TEXT FROM generate_series(1, 50) AS g(i)", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("UPDATE %s SET v = 'u2' WHERE id = 2", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = 3", src)))

	records1, checkpoint1, err := pullOneBatch(t, ctx, cfConn, makeRequest(lastOffset))
	require.NoError(t, err)

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s SELECT i, 'v' || i::TEXT FROM generate_series(51, 80) AS g(i)", src)))
	records2, checkpoint2, err := pullOneBatch(t, ctx, cfConn, makeRequest(checkpoint1))
	require.NoError(t, err)
	require.Greater(t, checkpoint2.ID, checkpoint1.ID)

	type cdcEvent struct {
		id   int64
		kind string
	}
	seen := map[cdcEvent]int{}
	for _, record := range append(append([]model.Record[model.RecordItems]{}, records1...), records2...) {
		switch typed := record.(type) {
		case *model.InsertRecord[model.RecordItems]:
			seen[cdcEvent{typed.Items.GetColumnValue("id").(types.QValueInt64).Val, "insert"}]++
		case *model.UpdateRecord[model.RecordItems]:
			seen[cdcEvent{typed.NewItems.GetColumnValue("id").(types.QValueInt64).Val, "update"}]++
		case *model.DeleteRecord[model.RecordItems]:
			seen[cdcEvent{typed.Items.GetColumnValue("id").(types.QValueInt64).Val, "delete"}]++
		default:
			t.Fatalf("unexpected record type %T", record)
		}
	}
	require.Len(t, seen, 82, "80 inserts + 1 update + 1 delete, each as a distinct event")
	for event, count := range seen {
		require.Equal(t, 1, count, "event %v must be emitted exactly once across batches", event)
	}
}

func (s CockroachDBSuite) Test_CDC_Schema_Delta_At_Event_Time() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdcdelta_" + s.suffix
	src := schema + ".delta_check"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", src)))

	cfConn := s.changefeedConnector(t)
	_, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:      flowName,
		TableNameMapping: map[string]string{src: "delta_dst"},
	})
	require.NoError(t, err)
	lastOffset, err := cfConn.GetLastOffset(ctx, flowName)
	require.NoError(t, err)

	schemas, err := cfConn.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: src, DestinationTableIdentifier: "delta_dst"}})
	require.NoError(t, err)

	// the cached schema predates the DDL: a column is added, a row is written
	// with it and the column is dropped again before the pull. The schema
	// delta must still type the column correctly, which requires reading the
	// source schema AS OF SYSTEM TIME of the row instead of the latest one.
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN extra INT8", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, v, extra) VALUES (2, 'b', 42)", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("ALTER TABLE %s DROP COLUMN extra", src)))

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            flowName,
		TableNameMapping:       map[string]model.SourceTableMapping{src: model.NewSourceTableMapping("delta_dst", nil)},
		TableNameSchemaMapping: map[string]*protos.TableSchema{"delta_dst": schemas[src]},
		LastOffset:             lastOffset,
		MaxBatchSize:           1000,
		InternalVersion:        shared.InternalVersion_Latest,
		IdleTimeout:            5 * time.Second,
	}
	records, _, err := pullOneBatch(t, ctx, cfConn, req)
	require.NoError(t, err)

	var sawExtra bool
	for _, record := range records {
		insert, ok := record.(*model.InsertRecord[model.RecordItems])
		if !ok {
			continue
		}
		if insert.Items.GetColumnValue("id") == (types.QValueInt64{Val: 2}) {
			require.Equal(t, types.QValueInt64{Val: 42}, insert.Items.GetColumnValue("extra"),
				"the added column must be typed by the schema at the row's commit timestamp")
			sawExtra = true
		}
	}
	require.True(t, sawExtra, "the row written with the added column must arrive")

	deltas := req.RecordStream.SchemaDeltas
	require.Len(t, deltas, 1)
	require.Len(t, deltas[0].AddedColumns, 1)
	require.Equal(t, "extra", deltas[0].AddedColumns[0].Name)
	require.Equal(t, string(types.QValueKindInt64), deltas[0].AddedColumns[0].Type)
}

func (s CockroachDBSuite) Test_CDC_Truncate_Is_Terminal() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdctrunc_" + s.suffix
	src := schema + ".trunc_victim"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", src)))
	err := s.runPullAgainstBreakage(ctx, flowName, src, func() error {
		return s.source.Exec(ctx, "TRUNCATE "+src)
	})
	require.Error(t, err)
	var irrecoverable *exceptions.CockroachChangefeedIrrecoverableError
	require.ErrorAs(t, err, &irrecoverable, "TRUNCATE must classify as irrecoverable, not burn retries: %v", err)
	require.Equal(t, "TABLE_TRUNCATED", irrecoverable.Code)
	require.ErrorContains(t, err, "resync")
}

func (s CockroachDBSuite) Test_CDC_Drop_Is_Terminal() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdcdrop_" + s.suffix
	src := schema + ".drop_victim"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", src)))
	err := s.runPullAgainstBreakage(ctx, flowName, src, func() error {
		return s.source.Exec(ctx, "DROP TABLE "+src)
	})
	require.Error(t, err)
	var irrecoverable *exceptions.CockroachChangefeedIrrecoverableError
	require.ErrorAs(t, err, &irrecoverable, "DROP must classify as irrecoverable, not burn retries: %v", err)
	require.Equal(t, "TABLE_DROPPED", irrecoverable.Code)
}

// runPullAgainstBreakage starts a live PullRecords on the given table, fires
// the breakage mid-feed and returns PullRecords' error.
func (s CockroachDBSuite) runPullAgainstBreakage(
	ctx context.Context, flowName string, src string, breakage func() error,
) error {
	t := s.t
	t.Helper()

	cfConn := s.changefeedConnector(t)
	_, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:      flowName,
		TableNameMapping: map[string]string{src: "breakage_dst"},
	})
	require.NoError(t, err)
	lastOffset, err := cfConn.GetLastOffset(ctx, flowName)
	require.NoError(t, err)

	schemas, err := cfConn.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: src, DestinationTableIdentifier: "breakage_dst"}})
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            flowName,
		TableNameMapping:       map[string]model.SourceTableMapping{src: model.NewSourceTableMapping("breakage_dst", nil)},
		TableNameSchemaMapping: map[string]*protos.TableSchema{"breakage_dst": schemas[src]},
		LastOffset:             lastOffset,
		MaxBatchSize:           1000,
		InternalVersion:        shared.InternalVersion_Latest,
		IdleTimeout:            time.Minute,
		RecordStream:           model.NewCDCStream[model.RecordItems](1024),
	}
	om := newCrdbCdcOtelManager(t)
	pullErr := make(chan error, 1)
	go func() {
		pullErr <- cfConn.PullRecords(ctx, shared.CatalogPool{}, om, req)
	}()
	go func() {
		for range req.RecordStream.GetRecords() {
		}
	}()

	// let the changefeed establish before breaking the table
	time.Sleep(3 * time.Second)
	require.NoError(t, breakage())

	select {
	case err := <-pullErr:
		return err
	case <-time.After(2 * time.Minute):
		t.Fatal("PullRecords did not return after the watched table broke")
		return nil
	}
}

func (s CockroachDBSuite) Test_CDC_Cursor_Past_GC_Is_Terminal() {
	t := s.t
	ctx := t.Context()
	schema := "e2e_test_" + s.suffix
	flowName := "cdcgc_" + s.suffix
	src := schema + ".gc_victim"

	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT8 PRIMARY KEY, v TEXT)", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s CONFIGURE ZONE USING gc.ttlseconds = 1", src)))
	// force a split inside the table: forced MVCC GC below is then scoped to
	// a range that lies fully within this table, so it can never eat MVCC
	// history of the other tests running in parallel on the shared cluster
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s SPLIT AT VALUES (9223372036854775807)", src)))
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", src)))

	cfConn := s.changefeedConnector(t)
	_, err := cfConn.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:      flowName,
		TableNameMapping: map[string]string{src: "gc_dst"},
	})
	require.NoError(t, err)
	lastOffset, err := cfConn.GetLastOffset(ctx, flowName)
	require.NoError(t, err)
	require.NoError(t, s.source.Exec(ctx, fmt.Sprintf("UPDATE %s SET v = 'b' WHERE id = 1", src)))

	schemas, err := cfConn.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: src, DestinationTableIdentifier: "gc_dst"}})
	require.NoError(t, err)

	// force MVCC GC past the stored cursor, but only on ranges lying fully
	// inside this table (the table-boundary split from the zone config takes
	// several seconds to reconcile). Needs the range leaseholder, so on
	// multi-node clusters (or without admin rights) this may never fire.
	forceGC := func() {
		_ = s.source.Exec(ctx, "SET allow_unsafe_internals = on")
		if err := s.source.Exec(ctx, fmt.Sprintf(
			`SELECT crdb_internal.kv_enqueue_replica(range_id, 'mvccGC', true) FROM [SHOW RANGES FROM TABLE %s]`+
				` WHERE start_key NOT LIKE '<before:%%' AND end_key NOT LIKE '<after:%%'`,
			src)); err != nil {
			t.Logf("could not enqueue MVCC GC: %v", err)
		}
	}

	deadline := time.Now().Add(75 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Skip("could not force MVCC GC past the cursor on this cluster (needs single node + admin), skipping")
		}
		time.Sleep(3 * time.Second)
		forceGC()

		attemptCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		req := &model.PullRecordsRequest[model.RecordItems]{
			FlowJobName:            flowName,
			TableNameMapping:       map[string]model.SourceTableMapping{src: model.NewSourceTableMapping("gc_dst", nil)},
			TableNameSchemaMapping: map[string]*protos.TableSchema{"gc_dst": schemas[src]},
			LastOffset:             lastOffset,
			MaxBatchSize:           1000,
			InternalVersion:        shared.InternalVersion_Latest,
			IdleTimeout:            2 * time.Second,
			RecordStream:           model.NewCDCStream[model.RecordItems](1024),
		}
		om := newCrdbCdcOtelManager(t)
		pullErr := make(chan error, 1)
		go func() {
			pullErr <- cfConn.PullRecords(attemptCtx, shared.CatalogPool{}, om, req)
		}()
		go func() {
			for range req.RecordStream.GetRecords() {
			}
		}()
		err := <-pullErr
		cancel()
		var irrecoverable *exceptions.CockroachChangefeedIrrecoverableError
		if errors.As(err, &irrecoverable) {
			require.Equal(t, "CURSOR_PAST_GC", irrecoverable.Code)
			require.ErrorContains(t, err, "resync")
			return
		}
		// cursor still inside the GC window: the pull just ran until the
		// attempt context expired, force GC again and retry
	}
}

type CockroachDBClickHouseSuite struct {
	e2e.GenericSuite
}

func TestCockroachDBClickHouseSuite(t *testing.T) {
	e2eshared.RunSuite(t, SetupCockroachDBClickHouseSuite)
}

func SetupCockroachDBClickHouseSuite(t *testing.T) CockroachDBClickHouseSuite {
	t.Helper()
	return CockroachDBClickHouseSuite{e2e.SetupClickHouseSuite(t, false, func(t *testing.T) (*e2e.CockroachDBSource, string, error) {
		t.Helper()
		suffix := "crdbch_" + strings.ToLower(common.RandomString(8))
		source, err := e2e.SetupCockroachDB(t, suffix)
		return source, suffix, err
	})(t)}
}

// Test_CDC_Simple runs a full CDC mirror (initial snapshot + changefeed) from
// CockroachDB to ClickHouse through the real workflow stack, covering inserts,
// updates and deletes end to end.
func (s CockroachDBClickHouseSuite) Test_CDC_Simple() {
	t := s.T()
	ctx := t.Context()

	srcTable := "test_cdc_simple"
	dstTable := "test_cdc_simple_dst"
	srcQualified := e2e.AttachSchema(s, srcTable)

	require.NoError(t, s.Source().Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (id INT8 PRIMARY KEY, ky TEXT NOT NULL, val TEXT NOT NULL)", srcQualified)))
	for i := range 5 {
		require.NoError(t, s.Source().Exec(ctx, fmt.Sprintf(
			"INSERT INTO %s (id, ky, val) VALUES (%d, 'init_key_%d', 'init_value_%d')", srcQualified, i+1, i, i)))
	}

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:   e2e.AddSuffix(s, srcTable),
		TableMappings: e2e.TableMappings(s, srcTable, dstTable),
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "initial snapshot loaded", srcTable, dstTable, "id,ky,val")

	for i := range 5 {
		e2e.EnvNoError(t, env, s.Source().Exec(ctx, fmt.Sprintf(
			"INSERT INTO %s (id, ky, val) VALUES (%d, 'cdc_key_%d', 'cdc_value_%d')", srcQualified, i+6, i, i)))
	}
	e2e.EnvNoError(t, env, s.Source().Exec(ctx, fmt.Sprintf("UPDATE %s SET val = 'updated' WHERE id = 2", srcQualified)))
	e2e.EnvNoError(t, env, s.Source().Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = 3", srcQualified)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "normalizing cdc inserts, an update and a delete",
		srcTable, dstTable, "id,ky,val")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

func (s CockroachDBClickHouseSuite) Test_QRep_Simple() {
	t := s.T()
	ctx := t.Context()

	srcTable := "test_qrep_simple"
	srcQualified := e2e.AttachSchema(s, srcTable)
	dstTable := "test_qrep_simple_dst"

	require.NoError(t, s.Source().Exec(ctx,
		fmt.Sprintf("CREATE TABLE %s (id INT8 PRIMARY KEY, val TEXT)", srcQualified)))
	for i := range 10 {
		require.NoError(t, s.Source().Exec(ctx,
			fmt.Sprintf("INSERT INTO %s (id, val) VALUES (%d, 'val%d')", srcQualified, i+1, i+1)))
	}

	qrepConfig := e2e.CreateQRepWorkflowConfig(t,
		e2e.AddSuffix(s, srcTable),
		srcQualified,
		dstTable,
		fmt.Sprintf("SELECT * FROM %s WHERE id BETWEEN {{.start}} AND {{.end}}", srcQualified),
		s.Peer().Name,
		"",
		true,
		"",
		"",
	)
	qrepConfig.SourceName = s.Source().GeneratePeer(t).Name
	qrepConfig.WatermarkColumn = "id"
	qrepConfig.NumRowsPerPartition = 3
	qrepConfig.Env = map[string]string{"PEERDB_NULLABLE": "true"}

	tc := e2e.NewTemporalClient(t)
	env := e2e.RunQRepFlowWorkflow(t, tc, qrepConfig)
	e2e.EnvWaitForFinished(t, env, 3*time.Minute)
	require.NoError(t, env.Error(ctx))

	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")
}

func (s CockroachDBClickHouseSuite) Test_QRep_Types() {
	t := s.T()
	ctx := t.Context()

	srcTable := "test_qrep_types"
	srcQualified := e2e.AttachSchema(s, srcTable)
	dstTable := "test_qrep_types_dst"

	setupCockroachDBTypesTable(s, srcTable)
	// row with NULLs in every nullable column
	require.NoError(t, s.Source().Exec(ctx, fmt.Sprintf("INSERT INTO %s DEFAULT VALUES", srcQualified)))

	qrepConfig := e2e.CreateQRepWorkflowConfig(t,
		e2e.AddSuffix(s, srcTable),
		srcQualified,
		dstTable,
		fmt.Sprintf("SELECT * FROM %s WHERE id BETWEEN {{.start}} AND {{.end}}", srcQualified),
		s.Peer().Name,
		"",
		true,
		"",
		"",
	)
	qrepConfig.SourceName = s.Source().GeneratePeer(t).Name
	qrepConfig.WatermarkColumn = "id"
	// nullable destination columns so the all-NULLs row round-trips as NULLs
	// instead of ClickHouse zero values
	qrepConfig.Env = map[string]string{"PEERDB_NULLABLE": "true"}

	tc := e2e.NewTemporalClient(t)
	env := e2e.RunQRepFlowWorkflow(t, tc, qrepConfig)
	e2e.EnvWaitForFinished(t, env, 3*time.Minute)
	require.NoError(t, env.Error(ctx))

	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable,
		"id,c_int8,c_decimal,c_uuid,c_jsonb,c_timestamptz,c_bool,c_text_array,c_mood")
}
