package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	connsnowflake "github.com/PeerDB-io/peerdb/flow/connectors/snowflake"
	"github.com/PeerDB-io/peerdb/flow/e2eshared"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
	"github.com/PeerDB-io/peerdb/flow/proto_conversions"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
	peerflow "github.com/PeerDB-io/peerdb/flow/workflows"
	"github.com/PeerDB-io/peerdb/flow/workflows/cdc_state"
)

func init() {
	// it's okay if the .env file is not present
	// we will use the default values
	testutil.LoadEnv()
}

type Suite interface {
	e2eshared.Suite
	T() *testing.T
	Suffix() string
	Source() SuiteSource
}

type PgSuite interface {
	Suite
	Connector() *connpostgres.PostgresConnector
}

type RowSource interface {
	Suite
	GetRows(table, cols string) (*model.QRecordBatch, error)
}

// waitIntervalSuite is implemented by suites whose destination reads count against an API rate limit
// shared by all concurrent CI runs, so their waits poll less often than every second.
type waitIntervalSuite interface {
	WaitInterval() time.Duration
}

func suiteWaitInterval(suite RowSource) time.Duration {
	if s, ok := suite.(waitIntervalSuite); ok {
		return s.WaitInterval()
	}
	return time.Second
}

type GenericSuite interface {
	RowSource
	Peer() *protos.Peer
	DestinationConnector() connectors.Connector
	DestinationTable(table string) string
}

func Schema(s Suite) string {
	return "e2e_test_" + s.Suffix()
}

func AttachSchema(s Suite, table string) string {
	return fmt.Sprintf("e2e_test_%s.%s", s.Suffix(), table)
}

func AddSuffix(s Suite, str string) string {
	return fmt.Sprintf("%s_%s", str, s.Suffix())
}

// InsertScript registers a transform script in the catalog's public.scripts
// table.
func InsertScript(t *testing.T, name string, lang string, source string) {
	t.Helper()

	pool, err := internal.GetCatalogConnectionPoolFromEnv(t.Context())
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(),
		"insert into public.scripts (name, lang, source) values ($1, $2, $3) on conflict do nothing",
		name, lang, source)
	require.NoError(t, err)
}

// Helper function to assert errors in go routines running concurrent to workflows
// This achieves two goals:
// 1. cancel workflow to avoid waiting on goroutine which has failed
// 2. get around t.FailNow being incorrect when called from non initial goroutine
func EnvNoError(t *testing.T, env WorkflowRun, err error) {
	t.Helper()

	if err != nil {
		env.Cancel(t.Context())
		t.Fatal("UNEXPECTED ERROR", err.Error())
	}
}

func EnvTrue(t *testing.T, env WorkflowRun, val bool) {
	t.Helper()

	if !val {
		env.Cancel(t.Context())
		t.Fatal("UNEXPECTED FALSE")
	}
}

func RequireEqualTables(suite RowSource, table string, cols string) {
	RequireEqualTablesWithNames(suite, table, table, cols)
}

func RequireEmptyDestinationTable(suite RowSource, dstTable string, cols string) {
	t := suite.T()
	t.Helper()

	rows, err := suite.GetRows(dstTable, cols)
	require.NoError(t, err)

	require.Empty(t, rows.Records)
}

func RequireEqualTablesWithNames(suite RowSource, srcTable string, dstTable string, cols string) {
	t := suite.T()
	t.Helper()

	sourceRows, err := suite.Source().GetRows(t.Context(), suite.Suffix(), srcTable, cols)
	require.NoError(t, err)

	rows, err := suite.GetRows(dstTable, cols)
	require.NoError(t, err)

	require.True(t, e2eshared.CheckEqualRecordBatches(t, sourceRows, rows))
}

func EnvEqualTablesWithNames(
	env WorkflowRun, suite RowSource, srcTable string, dstTable string, cols string,
) {
	t := suite.T()
	t.Helper()

	sourceRows, err := suite.Source().GetRows(t.Context(), suite.Suffix(), srcTable, cols)
	EnvNoError(t, env, err)

	rows, err := suite.GetRows(dstTable, cols)
	EnvNoError(t, env, err)

	EnvEqualRecordBatches(t, env, sourceRows, rows)
}

func EnvWaitForEqualTables(
	env WorkflowRun,
	suite RowSource,
	reason string,
	table string,
	cols string,
) {
	suite.T().Helper()
	EnvWaitForEqualTablesWithNames(env, suite, reason, table, table, cols)
}

func EnvWaitForEqualTablesWithNames(
	env WorkflowRun,
	suite RowSource,
	reason string,
	srcTable string,
	dstTable string,
	cols string,
) {
	suite.T().Helper()
	EnvWaitForEqualTablesWithNamesFunc(env, suite, reason, srcTable, dstTable, cols, e2eshared.CheckEqualRecordBatches)
}

// EnvWaitForEqualTablesWithNamesFunc is EnvWaitForEqualTablesWithNames with a caller-supplied comparison
// of the source and destination batches.
func EnvWaitForEqualTablesWithNamesFunc(
	env WorkflowRun,
	suite RowSource,
	reason string,
	srcTable string,
	dstTable string,
	cols string,
	equal func(t *testing.T, src *model.QRecordBatch, dst *model.QRecordBatch) bool,
) {
	t := suite.T()
	t.Helper()

	EnvWaitForEvery(t, env, 3*time.Minute, suiteWaitInterval(suite), reason, func() bool {
		t.Helper()

		sourceRows, err := suite.Source().GetRows(t.Context(), suite.Suffix(), srcTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		rows, err := suite.GetRows(dstTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		return equal(t, sourceRows, rows)
	})
}

// EnvWaitForEqualTablesWithNamesStaticSource is EnvWaitForEqualTablesWithNames for sources whose query API is
// rate limited across all concurrent CI runs: it reads the source once and then polls only the destination.
// Every source write must already be visible to queries, and nothing may write to the source during the wait.
func EnvWaitForEqualTablesWithNamesStaticSource(
	env WorkflowRun,
	suite RowSource,
	reason string,
	srcTable string,
	dstTable string,
	cols string,
) {
	t := suite.T()
	t.Helper()

	var sourceRows *model.QRecordBatch
	EnvWaitForEvery(t, env, 3*time.Minute, suiteWaitInterval(suite), reason, func() bool {
		t.Helper()

		if sourceRows == nil {
			rows, err := suite.Source().GetRows(t.Context(), suite.Suffix(), srcTable, cols)
			if err != nil {
				t.Log(err)
				return false
			}
			sourceRows = rows
		}

		rows, err := suite.GetRows(dstTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		return e2eshared.CheckEqualRecordBatches(t, sourceRows, rows)
	})
}

func EnvWaitForEqualTablesWithNames_Only(
	env WorkflowRun,
	suite RowSource,
	reason string,
	srcTable string,
	dstTable string,
	cols string,
) {
	t := suite.T()
	pgSource, ok := suite.Source().(*PostgresSource)
	if !ok {
		t.Fatal("EnvWaitForEqualTablesWithNames_Only only works with PostgresSource")
	}

	t.Helper()

	EnvWaitForEvery(t, env, 3*time.Minute, suiteWaitInterval(suite), reason, func() bool {
		t.Helper()

		sourceRows, err := pgSource.GetRowsOnly(t.Context(), suite.Suffix(), srcTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		rows, err := suite.GetRows(dstTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		return e2eshared.CheckEqualRecordBatches(t, sourceRows, rows)
	})
}

func EnvWaitForCount(
	env WorkflowRun,
	suite RowSource,
	reason string,
	dstTable string,
	cols string,
	expectedCount int,
) {
	t := suite.T()
	t.Helper()

	EnvWaitForEvery(t, env, 3*time.Minute, suiteWaitInterval(suite), reason, func() bool {
		t.Helper()

		rows, err := suite.GetRows(dstTable, cols)
		if err != nil {
			t.Log(err)
			return false
		}

		return len(rows.Records) == expectedCount
	})
}

func RequireEnvCanceled(t *testing.T, env WorkflowRun) {
	t.Helper()
	EnvWaitForFinished(t, env, time.Minute)
	if err := env.Error(t.Context()); err == nil {
		t.Fatal("Expected workflow to be canceled, not completed")
	} else if panicErr, ok := errors.AsType[*temporal.PanicError](err); ok {
		t.Fatalf("Workflow panic: %s %s", panicErr.Error(), panicErr.StackTrace())
	} else if _, ok := errors.AsType[*temporal.CanceledError](err); !ok {
		t.Fatalf("Expected workflow to be canceled, not %v", err)
	}
}

func SetupCDCFlowStatusQuery(t *testing.T, env WorkflowRun, config *protos.FlowConnectionConfigs) {
	t.Helper()
	pool, err := internal.GetCatalogConnectionPoolFromEnv(t.Context())
	if err != nil {
		env.Cancel(t.Context())
		t.Fatal("could not get catalog connection", err)
	}
	// errors expected while PeerFlowStatusQuery is setup
	counter := 0
	for {
		time.Sleep(time.Second)
		counter++
		status, err := internal.GetWorkflowStatus(t.Context(), pool, env.GetID())
		if err == nil {
			if status == protos.FlowStatus_STATUS_RUNNING || status == protos.FlowStatus_STATUS_COMPLETED {
				return
			} else if counter > 120 {
				env.Cancel(t.Context())
				t.Fatal("UNEXPECTED STATUS TIMEOUT", status)
			}
		} else if counter > 30 {
			env.Cancel(t.Context())
			t.Fatal("UNEXPECTED STATUS QUERY TIMEOUT", err.Error())
		} else if counter > 5 {
			// log the error for informational purposes
			t.Log(err.Error())
		}
	}
}

func CreateTableForQRep(ctx context.Context, conn *pgx.Conn, suffix string, tableName string) error {
	createMoodEnum := "CREATE TYPE mood AS ENUM ('happy', 'sad', 'angry');"

	tblFields := []string{
		"id UUID NOT NULL PRIMARY KEY",
		"card_id UUID",
		`"from" TIMESTAMP NOT NULL`,
		"price NUMERIC",
		"created_at TIMESTAMP NOT NULL",
		"updated_at TIMESTAMP NOT NULL",
		"transaction_hash BYTEA",
		"ownerable_type VARCHAR",
		"ownerable_id UUID",
		"user_nonce INTEGER",
		"transfer_type INTEGER DEFAULT 0 NOT NULL",
		"blockchain INTEGER NOT NULL",
		"deal_type VARCHAR",
		"deal_id UUID",
		"ethereum_transaction_id UUID",
		"ignore_price BOOLEAN DEFAULT false",
		"card_eth_value DOUBLE PRECISION",
		"paid_eth_price DOUBLE PRECISION",
		"card_bought_notified BOOLEAN DEFAULT false NOT NULL",
		"address NUMERIC(20,8)",
		"account_id UUID",
		"asset_id NUMERIC NOT NULL",
		"status INTEGER",
		"transaction_id UUID",
		"settled_at TIMESTAMP",
		"reference_id VARCHAR",
		"settle_at TIMESTAMP",
		"settlement_delay_reason INTEGER",
		"f1 text[]",
		"f2 bigint[]",
		"f3 int[]",
		"f4 varchar[]",
		"f5 jsonb",
		"f6 jsonb",
		"f7 jsonb",
		"f8 smallint",
		"f9 date[]",
		"f10 timestamp with time zone[]",
		"f11 timestamp without time zone[]",
		"f12 boolean[]",
		"f13 smallint[]",
		"my_date DATE",
		"old_date DATE",
		"my_time TIME",
		"my_mood mood",
		"myh HSTORE",
		`"geometryPoint" geometry(point)`,
		"geography_point geography(point)",
		"geometry_linestring geometry(linestring)",
		"geography_linestring geography(linestring)",
		"geometry_polygon geometry(polygon)",
		"geography_polygon geography(polygon)",
		"myreal REAL",
		"myreal2 REAL",
		"myreal3 REAL",
		"myinet INET",
		"mycidr CIDR",
		"mymac MACADDR",
	}
	tblFieldStr := strings.Join(tblFields, ",")
	if _, err := conn.Exec(
		ctx, createMoodEnum,
	); err != nil && !shared.IsSQLStateError(err, pgerrcode.DuplicateObject, pgerrcode.UniqueViolation) {
		return err
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE e2e_test_%s.%s (
			%s
		);`, suffix, tableName, tblFieldStr)); err != nil {
		return fmt.Errorf("error creating table for qrep tests: %w", err)
	}

	return nil
}

func generate20MBJson() ([]byte, error) {
	xn := make(map[string]any, 215000)
	for range 215000 {
		xn[uuid.NewString()] = uuid.NewString()
	}

	v, err := json.Marshal(xn)
	if err != nil {
		return nil, err
	}

	return v, nil
}

func PopulateSourceTable(ctx context.Context, conn *pgx.Conn, suffix string, tableName string, rowCount int) error {
	var id0 string
	rows := make([]string, 0, rowCount)
	for i := range rowCount - 1 {
		id := uuid.NewString()
		if i == 0 {
			id0 = id
		}
		row := fmt.Sprintf(`(
						'%s', '%s', CURRENT_TIMESTAMP, 3.86487206688919, CURRENT_TIMESTAMP,
						CURRENT_TIMESTAMP, E'\\\\xDEADBEEF', 'type1', '%s',
						1, 0, 1, 'dealType1',
						'%s', '%s', false, 1.2345,
						1.2345, false, 200.12345678, '%s',
						200, 1, '%s', CURRENT_TIMESTAMP, 'refID',
						CURRENT_TIMESTAMP, 1, ARRAY['text1', 'text2'], ARRAY[123, 456], ARRAY[789, 012],
						ARRAY['varchar1', 'varchar2'], '{"key": -8.02139037433155}',
						'[{"key1": "value1", "key2": "value2", "key3": "value3"}]',
						'{"key": "value"}', 15,'{2023-09-09,2029-08-10}',
							'{"2024-01-15 17:00:00+00","2024-01-16 14:30:00+00"}',
							'{"2026-01-17 10:00:00","2026-01-18 13:45:00"}',
							'{true, false}',
							'{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}',
							CURRENT_DATE, CURRENT_TIME,'happy', '"a"=>"b"','POINT(1 2)','POINT(40.7128 -74.0060)',
						'LINESTRING(0 0, 1 1, 2 2)',
						'LINESTRING(-74.0060 40.7128, -73.9352 40.7306, -73.9123 40.7831)',
						'POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))','POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))',
						pi(), 1, 1.0,
						'10.0.0.0/32', '1.1.10.2'::cidr, 'a1:b2:c3:d4:e5:f6'
					)`,
			id, uuid.NewString(), uuid.NewString(),
			uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString())
		rows = append(rows, row)
	}

	if _, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO e2e_test_%s.%s (
				id, card_id, "from", price, created_at,
				updated_at, transaction_hash, ownerable_type, ownerable_id,
				user_nonce, transfer_type, blockchain, deal_type,
				deal_id, ethereum_transaction_id, ignore_price, card_eth_value,
				paid_eth_price, card_bought_notified, address, account_id,
				asset_id, status, transaction_id, settled_at, reference_id,
				settle_at, settlement_delay_reason, f1, f2, f3, f4, f5, f6, f7, f8, f9, f10, f11, f12, f13, my_date,
				my_time, my_mood, myh,
				"geometryPoint", geography_point,geometry_linestring, geography_linestring,geometry_polygon, geography_polygon,
				myreal, myreal2, myreal3,
				myinet, mycidr, mymac
		) VALUES %s;
	`, suffix, tableName, strings.Join(rows, ","))); err != nil {
		return fmt.Errorf("error populating source table with initial data: %w", err)
	}

	// add a row where all the nullable fields are null
	if _, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO e2e_test_%s.%s (
			id, "from", created_at, updated_at,
			transfer_type, blockchain, card_bought_notified, asset_id
	) VALUES (
			'%s', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
			0, 1, false, 12345
	);`, suffix, tableName, uuid.NewString())); err != nil {
		return err
	}

	// generate a 20 MB json and update id0's col f5 to it
	v, err := generate20MBJson()
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`
		UPDATE e2e_test_%s.%s SET f5 = $1 WHERE id = $2;
	`, suffix, tableName), v, id0); err != nil {
		return err
	}

	// update my_date to a date before 1970
	if _, err := conn.Exec(ctx, fmt.Sprintf(`
		UPDATE e2e_test_%s.%s SET old_date = '1950-01-01' WHERE id = $1;
	`, suffix, tableName), id0); err != nil {
		return err
	}

	return nil
}

func CreateQRepWorkflowConfig(
	t *testing.T,
	flowJobName string,
	sourceTable string,
	dstTable string,
	query string,
	dest string,
	stagingPath string,
	setupDst bool,
	syncedAtCol string,
	isDeletedCol string,
) *protos.QRepConfig {
	t.Helper()

	return &protos.QRepConfig{
		FlowJobName:                flowJobName,
		WatermarkTable:             sourceTable,
		DestinationTableIdentifier: dstTable,
		SourceName:                 GeneratePostgresPeer(t).Name,
		DestinationName:            dest,
		Query:                      query,
		WatermarkColumn:            "updated_at",
		StagingPath:                stagingPath,
		WriteMode: &protos.QRepWriteMode{
			WriteType: protos.QRepWriteType_QREP_WRITE_MODE_APPEND,
		},
		NumRowsPerPartition:              1000,
		InitialCopyOnly:                  true,
		SyncedAtColName:                  syncedAtCol,
		SetupWatermarkTableOnDestination: setupDst,
		SoftDeleteColName:                isDeletedCol,
		Version:                          shared.InternalVersion_Latest,
	}
}

func RunQRepFlowWorkflow(t *testing.T, tc client.Client, config *protos.QRepConfig) WorkflowRun {
	t.Helper()

	client, err := NewApiClient()
	require.NoError(t, err)
	res, err := client.CreateQRepFlow(t.Context(), &protos.CreateQRepFlowRequest{QrepConfig: config})
	require.NoError(t, err)
	return WorkflowRun{
		WorkflowRun: tc.GetWorkflow(t.Context(), res.WorkflowId, ""),
		c:           tc,
	}
}

func GetOwnersSchema() *types.QRecordSchema {
	return &types.QRecordSchema{
		Fields: []types.QField{
			{Name: "id", Type: types.QValueKindString, Nullable: true},
			{Name: "card_id", Type: types.QValueKindString, Nullable: true},
			{Name: "from", Type: types.QValueKindTimestamp, Nullable: true},
			{Name: "price", Type: types.QValueKindNumeric, Nullable: true},
			{Name: "created_at", Type: types.QValueKindTimestamp, Nullable: true},
			{Name: "updated_at", Type: types.QValueKindTimestamp, Nullable: true},
			{Name: "transaction_hash", Type: types.QValueKindBytes, Nullable: true},
			{Name: "ownerable_type", Type: types.QValueKindString, Nullable: true},
			{Name: "ownerable_id", Type: types.QValueKindString, Nullable: true},
			{Name: "user_nonce", Type: types.QValueKindInt64, Nullable: true},
			{Name: "transfer_type", Type: types.QValueKindInt64, Nullable: true},
			{Name: "blockchain", Type: types.QValueKindInt64, Nullable: true},
			{Name: "deal_type", Type: types.QValueKindString, Nullable: true},
			{Name: "deal_id", Type: types.QValueKindString, Nullable: true},
			{Name: "ethereum_transaction_id", Type: types.QValueKindString, Nullable: true},
			{Name: "ignore_price", Type: types.QValueKindBoolean, Nullable: true},
			{Name: "card_eth_value", Type: types.QValueKindFloat64, Nullable: true},
			{Name: "paid_eth_price", Type: types.QValueKindFloat64, Nullable: true},
			{Name: "card_bought_notified", Type: types.QValueKindBoolean, Nullable: true},
			{Name: "address", Type: types.QValueKindNumeric, Nullable: true},
			{Name: "account_id", Type: types.QValueKindString, Nullable: true},
			{Name: "asset_id", Type: types.QValueKindNumeric, Nullable: true},
			{Name: "status", Type: types.QValueKindInt64, Nullable: true},
			{Name: "transaction_id", Type: types.QValueKindString, Nullable: true},
			{Name: "settled_at", Type: types.QValueKindTimestamp, Nullable: true},
			{Name: "reference_id", Type: types.QValueKindString, Nullable: true},
			{Name: "settle_at", Type: types.QValueKindTimestamp, Nullable: true},
			{Name: "settlement_delay_reason", Type: types.QValueKindInt64, Nullable: true},
			{Name: "f1", Type: types.QValueKindArrayString, Nullable: true},
			{Name: "f2", Type: types.QValueKindArrayInt64, Nullable: true},
			{Name: "f3", Type: types.QValueKindArrayInt32, Nullable: true},
			{Name: "f4", Type: types.QValueKindArrayString, Nullable: true},
			{Name: "f5", Type: types.QValueKindJSON, Nullable: true},
			{Name: "f6", Type: types.QValueKindJSON, Nullable: true},
			{Name: "f7", Type: types.QValueKindJSON, Nullable: true},
			{Name: "f8", Type: types.QValueKindInt16, Nullable: true},
			{Name: "f13", Type: types.QValueKindArrayInt16, Nullable: true},
			{Name: "my_date", Type: types.QValueKindDate, Nullable: true},
			{Name: "old_date", Type: types.QValueKindDate, Nullable: true},
			{Name: "my_time", Type: types.QValueKindTime, Nullable: true},
			{Name: "my_mood", Type: types.QValueKindString, Nullable: true},
			{Name: "geometryPoint", Type: types.QValueKindGeometry, Nullable: true},
			{Name: "geometry_linestring", Type: types.QValueKindGeometry, Nullable: true},
			{Name: "geometry_polygon", Type: types.QValueKindGeometry, Nullable: true},
			{Name: "geography_point", Type: types.QValueKindGeography, Nullable: true},
			{Name: "geography_linestring", Type: types.QValueKindGeography, Nullable: true},
			{Name: "geography_polygon", Type: types.QValueKindGeography, Nullable: true},
			{Name: "myreal", Type: types.QValueKindFloat32, Nullable: true},
			{Name: "myreal2", Type: types.QValueKindFloat32, Nullable: true},
			{Name: "myreal3", Type: types.QValueKindFloat32, Nullable: true},
		},
	}
}

func GetOwnersSelectorStringsSF() [2]string {
	schema := GetOwnersSchema()
	pgFields := make([]string, 0, len(schema.Fields))
	sfFields := make([]string, 0, len(schema.Fields))
	for _, field := range schema.Fields {
		pgFields = append(pgFields, fmt.Sprintf(`"%s"`, field.Name))
		if strings.HasPrefix(field.Name, "geo") {
			colName := connsnowflake.SnowflakeIdentifierNormalize(field.Name)

			// Have to apply a WKT transformation here,
			// else the sql driver we use receives the values as snowflake's OBJECT
			// which is troublesome to deal with. Now it receives it as string.
			sfFields = append(sfFields, fmt.Sprintf(`ST_ASWKT(%s) as %s`, colName, colName))
		} else {
			sfFields = append(sfFields, connsnowflake.SnowflakeIdentifierNormalize(field.Name))
		}
	}
	return [2]string{strings.Join(pgFields, ","), strings.Join(sfFields, ",")}
}

func ExpectedDestinationIdentifier(s GenericSuite, ident string) string {
	switch s.DestinationConnector().(type) {
	case *connsnowflake.SnowflakeConnector:
		return strings.ToUpper(ident)
	default:
		return ident
	}
}

func ExpectedDestinationTableName(s GenericSuite, table string) string {
	return ExpectedDestinationIdentifier(s, s.DestinationTable(table))
}

type testWriter struct {
	*testing.T
}

func (tw *testWriter) Write(p []byte) (int, error) {
	tw.T.Log(string(p))
	return len(p), nil
}

func NewTemporalClient(t *testing.T) client.Client {
	t.Helper()

	logger := slog.New(shared.NewSlogHandler(
		slog.NewJSONHandler(
			&testWriter{t},
			&slog.HandlerOptions{Level: slog.LevelWarn},
		),
	))

	var lastErr error
	deadline := time.Now().Add(time.Minute)
	for attempt := 1; ; attempt++ {
		tc, err := client.Dial(client.Options{
			HostPort: "localhost:7233",
			Logger:   logger,
		})
		if err == nil {
			return tc
		}
		lastErr = err
		if ctxErr := t.Context().Err(); ctxErr != nil {
			t.Fatalf("Failed to connect temporal client: %v", ctxErr)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Failed to connect temporal client after %d attempts: %v", attempt, lastErr)
		}
		t.Logf("Temporal client dial attempt %d failed: %v", attempt, err)
		time.Sleep(time.Second)
	}
}

func NewApiClient() (protos.FlowServiceClient, error) {
	// PEERDB_E2E_FLOW_API_ADDRESS points tests at a flow-api other than the local stack's
	client, err := grpc.NewClient(internal.GetEnvString("PEERDB_E2E_FLOW_API_ADDRESS", "0.0.0.0:8112"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return protos.NewFlowServiceClient(client), nil
}

type WorkflowRun struct {
	client.WorkflowRun
	c client.Client
}

func GetPeerflow(ctx context.Context, catalog shared.CatalogPool, tc client.Client, flowName string) (WorkflowRun, error) {
	var workflowID string
	if err := catalog.QueryRow(
		ctx, "select workflow_id from flows where name = $1", flowName,
	).Scan(&workflowID); err != nil {
		return WorkflowRun{}, fmt.Errorf("failed to get workflow_id for flow %s: %w", flowName, err)
	}
	return WorkflowRun{WorkflowRun: tc.GetWorkflow(ctx, workflowID, ""), c: tc}, nil
}

func ExecutePeerflow(t *testing.T, tc client.Client, config *protos.FlowConnectionConfigs) WorkflowRun {
	t.Helper()

	client, err := NewApiClient()
	require.NoError(t, err)
	res, err := client.CreateCDCFlow(t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: config})
	require.NoError(t, err)
	return WorkflowRun{
		WorkflowRun: tc.GetWorkflow(t.Context(), res.WorkflowId, ""),
		c:           tc,
	}
}

func ExecuteDropFlow(ctx context.Context, tc client.Client, config *protos.FlowConnectionConfigs) WorkflowRun {
	return ExecuteWorkflow(ctx, tc, shared.PeerFlowTaskQueue, peerflow.DropFlowWorkflow, &protos.DropFlowInput{
		FlowJobName:           config.FlowJobName,
		DropFlowStats:         false,
		FlowConnectionConfigs: proto_conversions.FlowConnectionConfigsToCore(config),
	})
}

func ExecuteWorkflow(ctx context.Context, tc client.Client, taskQueueID shared.TaskQueueID, wf any, args ...any) WorkflowRun {
	taskQueue := internal.PeerFlowTaskQueueName(taskQueueID)

	wr, err := tc.ExecuteWorkflow(
		ctx,
		client.StartWorkflowOptions{
			TaskQueue:                taskQueue,
			WorkflowExecutionTimeout: 5 * time.Minute,
		},
		wf,
		args...,
	)
	if err != nil {
		panic(err)
	}
	return WorkflowRun{
		WorkflowRun: wr,
		c:           tc,
	}
}

func (env WorkflowRun) Finished(ctx context.Context) bool {
	desc, err := env.c.DescribeWorkflow(ctx, env.GetID(), "")
	if err != nil {
		return false
	}
	return desc.RawResponse.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING
}

func (env WorkflowRun) Error(ctx context.Context) error {
	if env.Finished(ctx) {
		return env.Get(ctx, nil)
	} else {
		return nil
	}
}

func (env WorkflowRun) Cancel(ctx context.Context) {
	_ = env.c.CancelWorkflow(ctx, env.GetID(), "")
	// otherwise mirrors status stays running forever
	if catalog, err := internal.GetCatalogConnectionPoolFromEnv(ctx); err == nil {
		_, _ = catalog.Exec(ctx,
			"update flows set status = $1 where workflow_id = $2",
			int32(protos.FlowStatus_STATUS_TERMINATED), env.GetID())
	}
}

func (env WorkflowRun) Query(ctx context.Context, queryType string, args ...any) (converter.EncodedValue, error) {
	return env.c.QueryWorkflow(ctx, env.GetID(), "", queryType, args...)
}

// catalogTestAccessPool is a pgxpool with application_name="catalog_test_access"
// so test-side catalog reads are not collateral damage when other tests issue
// pg_terminate_backend WHERE application_name='peerdb' (see api_test.go).
var catalogTestAccessPool = sync.OnceValues(func() (*pgxpool.Pool, error) {
	ctx := context.Background()
	connStr := internal.GetCatalogConnectionStringFromEnv(ctx)
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "catalog_test_access"
	cfg.MaxConns = 3
	return pgxpool.NewWithConfig(ctx, cfg)
})

func CatalogTestAccessPool() (*pgxpool.Pool, error) {
	return catalogTestAccessPool()
}

func (env WorkflowRun) GetFlowStatus(t *testing.T) protos.FlowStatus {
	t.Helper()
	pool, err := catalogTestAccessPool()
	EnvNoError(t, env, err)
	status, err := internal.GetWorkflowStatus(t.Context(), shared.CatalogPool{Pool: pool}, env.GetID())
	EnvNoError(t, env, err)
	return status
}

func SignalWorkflow[T any](ctx context.Context, env WorkflowRun, signal model.TypedSignal[T], value T) {
	err := env.c.SignalWorkflow(ctx, env.GetID(), "", signal.Name, value)
	if err != nil {
		panic(err)
	}
}

func RequireEqualTableSchemas(t *testing.T, expected *protos.TableSchema, actual *protos.TableSchema) bool {
	t.Helper()

	var diffs []string
	if expected.TableIdentifier != actual.TableIdentifier {
		diffs = append(diffs, fmt.Sprintf("table identifier: expected %s, got %s", expected.TableIdentifier, actual.TableIdentifier))
	}
	if expected.IsReplicaIdentityFull != actual.IsReplicaIdentityFull {
		diffs = append(diffs, fmt.Sprintf("replica identity full: expected %t, got %t",
			expected.IsReplicaIdentityFull, actual.IsReplicaIdentityFull))
	}
	if expected.NullableEnabled != actual.NullableEnabled {
		diffs = append(diffs, fmt.Sprintf("nullable enabled: expected %t, got %t", expected.NullableEnabled, actual.NullableEnabled))
	}
	if expected.System != actual.System {
		diffs = append(diffs, fmt.Sprintf("system: expected %s, got %s", expected.System, actual.System))
	}
	if slices.Compare(expected.PrimaryKeyColumns, actual.PrimaryKeyColumns) != 0 {
		diffs = append(diffs, fmt.Sprintf("primary key columns: expected %v, got %v", expected.PrimaryKeyColumns, actual.PrimaryKeyColumns))
	}

	sortAndExtractColumns := func(cols []*protos.FieldDescription) ([]string, []string, []int32, []bool) {
		sorted := slices.Clone(cols)
		slices.SortFunc(sorted, func(a, b *protos.FieldDescription) int {
			return strings.Compare(a.Name, b.Name)
		})

		colNames := make([]string, 0, len(sorted))
		colTypes := make([]string, 0, len(sorted))
		colTypmods := make([]int32, 0, len(sorted))
		colNullables := make([]bool, 0, len(sorted))

		for _, col := range sorted {
			colNames = append(colNames, col.Name)
			colTypes = append(colTypes, col.Type)
			colTypmods = append(colTypmods, col.TypeModifier)
			colNullables = append(colNullables, col.Nullable)
		}
		return colNames, colTypes, colTypmods, colNullables
	}

	expectedColNames, expectedColTypes, expectedTypmods, expectedNullables := sortAndExtractColumns(expected.Columns)
	actualColNames, actualColTypes, actualTypmods, actualNullables := sortAndExtractColumns(actual.Columns)

	if !slices.Equal(expectedColNames, actualColNames) {
		diffs = append(diffs, fmt.Sprintf("column names: expected %v, got %v", expectedColNames, actualColNames))
	}
	if !slices.Equal(expectedColTypes, actualColTypes) {
		diffs = append(diffs, fmt.Sprintf("column types: expected %v, got %v", expectedColTypes, actualColTypes))
	}
	if !slices.Equal(expectedTypmods, actualTypmods) {
		diffs = append(diffs, fmt.Sprintf("column typmods: expected %v, got %v", expectedTypmods, actualTypmods))
	}
	if !slices.Equal(expectedNullables, actualNullables) {
		diffs = append(diffs, fmt.Sprintf("column nullables: expected %v, got %v", expectedNullables, actualNullables))
	}

	if len(diffs) > 0 {
		t.Logf("table schema mismatch:\n  %s", strings.Join(diffs, "\n  "))
		return false
	}

	return true
}

func ExpectedDestinationSchema(s GenericSuite, dstTable string, userColumns []*protos.FieldDescription) *protos.TableSchema {
	idCol := ExpectedDestinationIdentifier(s, "id")
	schema := &protos.TableSchema{
		TableIdentifier: ExpectedDestinationTableName(s, dstTable),
		System:          protos.TypeSystem_Q,
	}

	switch s.DestinationConnector().(type) {
	case *connclickhouse.ClickHouseConnector:
		for _, col := range userColumns {
			col.Nullable = false
			schema.Columns = append(schema.Columns, col)
		}
		schema.Columns = append(schema.Columns,
			&protos.FieldDescription{Name: "_peerdb_is_deleted", Type: string(types.QValueKindUInt8), TypeModifier: -1},
			&protos.FieldDescription{Name: "_peerdb_synced_at", Type: string(types.QValueKindTimestamp), TypeModifier: -1},
			&protos.FieldDescription{Name: "_peerdb_version", Type: string(types.QValueKindUInt64), TypeModifier: -1},
		)
	case *connpostgres.PostgresConnector:
		schema.PrimaryKeyColumns = []string{idCol}
		for _, col := range userColumns {
			col.Nullable = col.Name != idCol
			schema.Columns = append(schema.Columns, col)
		}
		schema.Columns = append(schema.Columns,
			&protos.FieldDescription{Name: "_PEERDB_SYNCED_AT", Type: string(types.QValueKindTimestamp), TypeModifier: -1, Nullable: true},
		)
	default:
		panic(fmt.Sprintf("ExpectedDestinationSchema: unsupported destination connector %T", s.DestinationConnector()))
	}
	return schema
}

func RequireEqualRecordBatches(t *testing.T, q *model.QRecordBatch, other *model.QRecordBatch) {
	t.Helper()
	require.True(t, e2eshared.CheckEqualRecordBatches(t, q, other))
}

func EnvEqualRecordBatches(t *testing.T, env WorkflowRun, q *model.QRecordBatch, other *model.QRecordBatch) {
	t.Helper()
	EnvTrue(t, env, e2eshared.CheckEqualRecordBatches(t, q, other))
}

func EnvWaitFor(t *testing.T, env WorkflowRun, timeout time.Duration, reason string, f func() bool) {
	t.Helper()
	EnvWaitForEvery(t, env, timeout, time.Second, reason, f)
}

func EnvWaitForEvery(t *testing.T, env WorkflowRun, timeout time.Duration, interval time.Duration, reason string, f func() bool) {
	t.Helper()
	t.Log("WaitFor", reason, time.Now())

	deadline := time.Now().Add(timeout)
	for !f() {
		if time.Now().After(deadline) {
			env.Cancel(t.Context())
			t.Fatal("UNEXPECTED TIMEOUT", reason, time.Now())
		}
		time.Sleep(interval)
		if err := t.Context().Err(); err != nil {
			t.Fatal(reason, err)
		}
	}
}

func EnvWaitForFinished(t *testing.T, env WorkflowRun, timeout time.Duration) {
	t.Helper()

	EnvWaitFor(t, env, timeout, "finish", func() bool {
		t.Helper()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		desc, err := env.c.DescribeWorkflow(ctx, env.GetID(), "")
		if err != nil {
			t.Log("Not finished", err)
			return false
		}
		status := desc.RawResponse.GetWorkflowExecutionInfo().GetStatus()
		if status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Log("Finished Status", status)
			return true
		}
		return false
	})
}

func EnvGetWorkflowState(t *testing.T, env WorkflowRun) cdc_state.CDCFlowWorkflowState {
	t.Helper()
	var state cdc_state.CDCFlowWorkflowState
	val, err := env.Query(t.Context(), shared.CDCFlowStateQuery)
	EnvNoError(t, env, err)
	EnvNoError(t, env, val.Get(&state))
	return state
}

func EnvGetRunID(t *testing.T, env WorkflowRun) string {
	t.Helper()
	execData, err := env.c.DescribeWorkflow(t.Context(), env.GetID(), "")
	require.NoError(t, err)
	return execData.RawResponse.WorkflowExecutionInfo.Execution.RunId
}

// pendingBatches counts batches synced but not normalized. Shared-stream sources track them for the
// whole mirror, query-based CDC sources per table.
func pendingBatches(ctx context.Context, catalog shared.CatalogPool, flowJobName string) (int64, error) {
	var pending int64
	err := catalog.QueryRow(ctx, `SELECT
		COALESCE((SELECT sync_batch_id - COALESCE(normalize_batch_id, 0)
			FROM metadata_last_sync_state WHERE job_name = $1), 0) +
		COALESCE((SELECT SUM(synced_batch_id - normalized_batch_id)::bigint
			FROM query_cdc_replication_state WHERE flow_name = $1), 0)`,
		flowJobName).Scan(&pending)
	return pending, err
}

// syncedBatches is the last synced batch of the mirror, summed over tables for query-based CDC sources.
func syncedBatches(ctx context.Context, catalog shared.CatalogPool, flowJobName string) (int64, error) {
	var synced int64
	err := catalog.QueryRow(ctx, `SELECT
		COALESCE((SELECT sync_batch_id FROM metadata_last_sync_state WHERE job_name = $1), 0) +
		COALESCE((SELECT SUM(synced_batch_id)::bigint FROM query_cdc_replication_state WHERE flow_name = $1), 0)`,
		flowJobName).Scan(&synced)
	return synced, err
}
