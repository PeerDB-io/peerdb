//go:build tilt

package connpostgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// readGenerationExprs returns attgenerated and the expression of each generated column of table.
func readGenerationExprs(t *testing.T, c *PostgresConnector, table string) map[string][2]string {
	t.Helper()
	rows, err := c.conn.Query(t.Context(), `SELECT a.attname::text, a.attgenerated::text, pg_get_expr(d.adbin, d.adrelid)
		FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE a.attrelid = $1::regclass AND a.attgenerated <> ''`, table)
	require.NoError(t, err)
	got := make(map[string][2]string)
	var name, kind, expr string
	_, err = pgx.ForEachRow(rows, []any{&name, &kind, &expr}, func() error {
		got[name] = [2]string{kind, expr}
		return nil
	})
	require.NoError(t, err)
	return got
}

func setupNormalizedTable(t *testing.T, c *PostgresConnector, table string, schema *protos.TableSchema) error {
	t.Helper()
	tx, err := c.StartSetupNormalizedTables(t.Context())
	require.NoError(t, err)
	defer c.CleanupSetupNormalizedTables(t.Context(), tx)
	if _, err := c.SetupNormalizedTable(t.Context(), tx, &protos.SetupNormalizedTableBatchInput{}, table, schema,
		protos.DBType_POSTGRES,
	); err != nil {
		return err
	}
	return c.FinishSetupNormalizedTables(t.Context(), tx)
}

// TestCreateGeneratedColumns discovers a source table with generated columns and creates its destination table,
// which must generate them with the same expressions, as pgoutput doesn't always send their values.
func TestCreateGeneratedColumns(t *testing.T) {
	ctx := t.Context()
	c, schemaName := setupDB(t, "create_generated")
	defer c.Close()
	defer teardownDB(t, c.conn, schemaName)
	schema := common.QuoteIdentifier(schemaName)
	pgVersion, err := c.MajorVersion(ctx)
	require.NoError(t, err)

	virtual := ""
	if pgVersion >= shared.POSTGRES_18 {
		virtual = ", v int GENERATED ALWAYS AS (a + b) VIRTUAL"
	}
	// twice is outside pg_catalog, so its expression comes out schema-qualified; skipped reads the excluded column
	_, err = c.conn.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION %[1]s.twice(int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT $1 * 2';
		CREATE TABLE %[1]s.src(id int PRIMARY KEY, a int, b int, excluded int,
			s int GENERATED ALWAYS AS (%[1]s.twice(a) + b) STORED,
			skipped int GENERATED ALWAYS AS (a + excluded) STORED%[2]s);
		INSERT INTO %[1]s.src(id, a, b, excluded) VALUES (1, 101, 202, 3)`, schema, virtual))
	require.NoError(t, err)

	srcTable := schemaName + ".src"
	discovered, err := c.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_PG,
		[]*protos.TableMapping{{SourceTableIdentifier: srcTable, Exclude: []string{"excluded"}}})
	require.NoError(t, err)
	byName := make(map[string]*protos.FieldDescription)
	for _, column := range discovered[srcTable].Columns {
		byName[column.Name] = column
	}
	require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_STORED, byName["s"].GeneratedKind)
	require.Equal(t, fmt.Sprintf("(%s.twice(a) + b)", schemaName), byName["s"].GeneratedExpr)
	// without the excluded column the destination can't compute it, so it stays plain
	require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_NONE, byName["skipped"].GeneratedKind)
	require.Empty(t, byName["skipped"].GeneratedExpr)
	require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_NONE, byName["a"].GeneratedKind)

	// the Q type system leaves generated columns to the old plain behaviour
	discoveredQ, err := c.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: srcTable}})
	require.NoError(t, err)
	for _, column := range discoveredQ[srcTable].Columns {
		require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_NONE, column.GeneratedKind, column.Name)
	}

	dstTable := schemaName + ".dst"
	require.NoError(t, setupNormalizedTable(t, c, dstTable, discovered[srcTable]))
	want := map[string][2]string{"s": {"s", fmt.Sprintf("(%s.twice(a) + b)", schemaName)}}
	if pgVersion >= shared.POSTGRES_18 {
		want["v"] = [2]string{"v", "(a + b)"}
	}
	require.Equal(t, want, readGenerationExprs(t, c, dstTable))

	// normalize and the initial load write only the columns the destination doesn't generate
	_, err = c.conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.dst(id, a, b, skipped) VALUES (1, 101, 202, 104)`, schema))
	require.NoError(t, err)
	var got string
	require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf("SELECT s || '|' || skipped FROM %s.dst", schema)).Scan(&got))
	require.Equal(t, "404|104", got)

	// a destination without the expression's function fails with an error that names the generated column
	_, err = c.conn.Exec(ctx, fmt.Sprintf("DROP FUNCTION %s.twice CASCADE", schema))
	require.NoError(t, err)
	err = setupNormalizedTable(t, c, schemaName+".dst_missing_function", discovered[srcTable])
	require.ErrorContains(t, err, fmt.Sprintf(`generated columns "s" AS ((%s.twice(a) + b))`, schemaName))
	require.ErrorContains(t, err, "function "+schemaName+".twice(integer) does not exist")
}

// TestWholeRowKeyLeavesOutGeneratedColumns checks the key of a replica identity full table without a primary key:
// the old row has the generated columns only if the publication sends them, so the key can't include them.
func TestWholeRowKeyLeavesOutGeneratedColumns(t *testing.T) {
	ctx := t.Context()
	c, schemaName := setupDB(t, "whole_row_generated")
	defer c.Close()
	defer teardownDB(t, c.conn, schemaName)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.src(a int, g int GENERATED ALWAYS AS (a * 2) STORED, b text);
		ALTER TABLE %[1]s.src REPLICA IDENTITY FULL`, common.QuoteIdentifier(schemaName)))
	require.NoError(t, err)

	srcTable := schemaName + ".src"
	for system, want := range map[protos.TypeSystem][]string{
		protos.TypeSystem_PG: {"a", "b"},
		// other destinations order or deduplicate by this key, so they keep every column
		protos.TypeSystem_Q: {"a", "g", "b"},
	} {
		discovered, err := c.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, system,
			[]*protos.TableMapping{{SourceTableIdentifier: srcTable}})
		require.NoError(t, err)
		require.Equal(t, want, discovered[srcTable].PrimaryKeyColumns, system.String())
	}
}

// TestAddGeneratedColumn replays an added column that the source generates. The destination generates it too,
// which also computes it for the rows the destination already has.
func TestAddGeneratedColumn(t *testing.T) {
	ctx := t.Context()
	c, schemaName := setupDB(t, "add_generated")
	defer c.Close()
	defer teardownDB(t, c.conn, schemaName)
	schema := common.QuoteIdentifier(schemaName)
	_, err := c.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.dst(id int PRIMARY KEY, a int);
		INSERT INTO %[1]s.dst VALUES (1, 21)`, schema))
	require.NoError(t, err)

	dstTable := schemaName + ".dst"
	require.NoError(t, c.ReplayTableSchemaDeltas(ctx, nil, "add_generated", nil, []*protos.TableSchemaDelta{{
		SrcTableName: dstTable,
		DstTableName: dstTable,
		System:       protos.TypeSystem_PG,
		AddedColumns: []*protos.FieldDescription{{
			Name: "g", Type: "int4", TypeModifier: -1, Nullable: true,
			GeneratedKind: protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_STORED, GeneratedExpr: "(a * 2)",
		}},
	}}, nil, shared.InternalVersion_Latest, protos.DBType_POSTGRES))

	require.Equal(t, map[string][2]string{"g": {"s", "(a * 2)"}}, readGenerationExprs(t, c, dstTable))
	var g int32
	require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf("SELECT g FROM %s.dst", schema)).Scan(&g))
	require.Equal(t, int32(42), g)
}

// TestCDCAddedGeneratedColumn adds generated columns to a mirrored source table and pulls the change through a real
// slot. A Postgres 18+ publication that PeerDB creates sends stored generated columns, so the relation message
// carries them and the schema delta adds them as generated, except one that reads an excluded column. Before 18,
// pgoutput doesn't send them, so nothing is added. It runs on the ancillary Postgres, whose version follows the
// CI matrix, unlike the catalog's.
func TestCDCAddedGeneratedColumn(t *testing.T) {
	ctx := t.Context()
	c, err := NewPostgresConnector(ctx, nil, internal.GetAncillaryPostgresConfigFromEnv())
	require.NoError(t, err)
	defer c.Close()
	schemaName := fmt.Sprintf("cdc_added_generated_%d", time.Now().UnixNano())
	_, err = c.conn.Exec(ctx, "CREATE SCHEMA "+common.QuoteIdentifier(schemaName))
	require.NoError(t, err)
	defer teardownDB(t, c.conn, schemaName)
	schema := common.QuoteIdentifier(schemaName)
	pgVersion, err := c.MajorVersion(ctx)
	require.NoError(t, err)

	_, err = c.conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s.src(id int PRIMARY KEY, a int, excluded int)", schema))
	require.NoError(t, err)
	srcTable := schemaName + ".src"
	dstTable := schemaName + ".dst"
	discovered, err := c.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_PG,
		[]*protos.TableMapping{{SourceTableIdentifier: srcTable, Exclude: []string{"excluded"}}})
	require.NoError(t, err)
	require.NoError(t, setupNormalizedTable(t, c, dstTable, discovered[srcTable]))

	flowJobName := schemaName
	_, err = c.SetupReplication(ctx, shared.CatalogPool{}, &protos.SetupReplicationInput{
		FlowJobName:      flowJobName,
		TableNameMapping: map[string]string{srcTable: dstTable},
	})
	require.NoError(t, err)
	defer func() {
		if c.replConn != nil {
			require.NoError(t, c.replConn.Close(ctx))
		}
		// the walsender releases the slot shortly after its connection closes
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			assert.NoError(collect, c.PullFlowCleanup(ctx, flowJobName))
		}, 10*time.Second, 100*time.Millisecond)
	}()

	var pubgencols string
	require.NoError(t, c.conn.QueryRow(ctx,
		"SELECT coalesce(to_jsonb(p)->>'pubgencols', '') FROM pg_publication p WHERE pubname = $1",
		GetDefaultPublicationName(flowJobName)).Scan(&pubgencols))
	if pgVersion >= shared.POSTGRES_18 {
		require.Equal(t, "s", pubgencols)
	} else {
		require.Empty(t, pubgencols)
	}

	_, err = c.conn.Exec(ctx, fmt.Sprintf(`
		ALTER TABLE %[1]s.src ADD COLUMN g int GENERATED ALWAYS AS (a * 2) STORED,
			ADD COLUMN h int GENERATED ALWAYS AS (a + excluded) STORED;
		INSERT INTO %[1]s.src(id, a, excluded) VALUES (1, 21, 1)`, schema))
	require.NoError(t, err)

	var relID uint32
	require.NoError(t, c.conn.QueryRow(ctx, "SELECT $1::regclass::oid", srcTable).Scan(&relID))
	require.NoError(t, c.SetupReplConn(ctx, nil))
	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)
	req := &model.PullRecordsRequest[model.PgItems]{
		FlowJobName:           flowJobName,
		RecordStream:          model.NewCDCStream[model.PgItems](10),
		SrcTableIDNameMapping: map[uint32]string{relID: srcTable},
		TableNameMapping: map[string]model.SourceTableMapping{
			srcTable: {Name: dstTable, Exclude: map[string]struct{}{"excluded": {}}},
		},
		TableNameSchemaMapping: map[string]*protos.TableSchema{dstTable: discovered[srcTable]},
		MaxBatchSize:           1,
		IdleTimeout:            10 * time.Second,
		InternalVersion:        shared.InternalVersion_Latest,
	}
	var records []model.Record[model.PgItems]
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for record := range req.RecordStream.GetRecords() {
			records = append(records, record)
		}
	}()
	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	require.NoError(t, err)
	// a schema delta is audited with the activity's workflow ID, so the pull has to run as an activity
	activityEnv := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	activityEnv.RegisterActivityWithOptions(func(ctx context.Context) error {
		return c.PullPg(ctx, catalogPool, otelManager, req)
	}, activity.RegisterOptions{Name: "PullPg"})
	_, err = activityEnv.ExecuteActivity("PullPg")
	require.NoError(t, err)
	<-drained

	require.Len(t, records, 1)
	insert, ok := records[0].(*model.InsertRecord[model.PgItems])
	require.True(t, ok, records[0].Kind())

	if pgVersion < shared.POSTGRES_18 {
		require.Empty(t, req.RecordStream.SchemaDeltas)
		require.Nil(t, insert.Items.GetColumnValue("g"))
		return
	}

	require.Len(t, req.RecordStream.SchemaDeltas, 1)
	delta := req.RecordStream.SchemaDeltas[0]
	require.Equal(t, dstTable, delta.DstTableName)
	require.Len(t, delta.AddedColumns, 2)
	require.Equal(t, "g", delta.AddedColumns[0].Name)
	require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_STORED, delta.AddedColumns[0].GeneratedKind)
	require.Equal(t, "(a * 2)", delta.AddedColumns[0].GeneratedExpr)
	// without the excluded column the destination can't compute it, so it stays plain and takes the sent value
	require.Equal(t, "h", delta.AddedColumns[1].Name)
	require.Equal(t, protos.GeneratedColumnKind_GENERATED_COLUMN_KIND_NONE, delta.AddedColumns[1].GeneratedKind)
	require.Empty(t, delta.AddedColumns[1].GeneratedExpr)
	require.Equal(t, "42", string(insert.Items.GetColumnValue("g")))
	require.Equal(t, "22", string(insert.Items.GetColumnValue("h")))

	require.NoError(t, c.ReplayTableSchemaDeltas(ctx, nil, flowJobName, nil, req.RecordStream.SchemaDeltas, nil,
		shared.InternalVersion_Latest, protos.DBType_POSTGRES))
	require.Equal(t, map[string][2]string{"g": {"s", "(a * 2)"}}, readGenerationExprs(t, c, dstTable))
}
