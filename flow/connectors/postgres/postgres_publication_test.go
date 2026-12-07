//go:build tilt

package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func createSchema(t *testing.T, conn *pgx.Conn) string {
	t.Helper()
	schema := "pub_" + strings.ToLower(common.RandomString(8))
	_, err := conn.Exec(t.Context(), "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(t.Context(), fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})
	return schema
}

func createPublication(t *testing.T, conn *pgx.Conn, pubName string) {
	t.Helper()
	_, err := conn.Exec(t.Context(), "CREATE PUBLICATION "+pubName)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(t.Context(), "DROP PUBLICATION IF EXISTS "+pubName)
	})
}

func createTableInPublication(t *testing.T, conn *pgx.Conn, schema, table, pubName string) {
	t.Helper()
	ctx := t.Context()
	_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s.%s (id INT PRIMARY KEY)", schema, table))
	require.NoError(t, err)
	_, err = conn.Exec(ctx, fmt.Sprintf("ALTER PUBLICATION %s ADD TABLE %s.%s", pubName, schema, table))
	require.NoError(t, err)
}

func TestRemoveTablesFromPublication(t *testing.T) {
	t.Parallel()
	connector, err := NewPostgresConnector(t.Context(), nil, internal.GetCatalogPostgresConfigFromEnv(t.Context()))
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })

	schema := createSchema(t, connector.conn)
	flowJobName := "remove_pub_" + strings.ToLower(common.RandomString(6))
	pubName := GetDefaultPublicationName(flowJobName)
	createPublication(t, connector.conn, pubName)
	createTableInPublication(t, connector.conn, schema, "stay", pubName)
	createTableInPublication(t, connector.conn, schema, "to_remove", pubName)
	createTableInPublication(t, connector.conn, schema, "to_drop", pubName)

	// Nil/empty input is a no-op
	require.NoError(t, connector.RemoveTablesFromPublication(t.Context(), nil))
	require.NoError(t, connector.RemoveTablesFromPublication(t.Context(), &protos.RemoveTablesFromPublicationInput{}))

	// Table exists in publication get successfully removed
	err = connector.RemoveTablesFromPublication(t.Context(), &protos.RemoveTablesFromPublicationInput{
		FlowJobName: flowJobName,
		TablesToRemove: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".to_remove"},
		},
	})
	require.NoError(t, err)

	// Table already removed from publication does not error
	err = connector.RemoveTablesFromPublication(t.Context(), &protos.RemoveTablesFromPublicationInput{
		FlowJobName: flowJobName,
		TablesToRemove: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".to_remove"},
		},
	})
	require.NoError(t, err)

	// Table dropped from database does not error
	_, err = connector.conn.Exec(t.Context(), fmt.Sprintf("DROP TABLE %s.to_drop", schema))
	require.NoError(t, err)
	err = connector.RemoveTablesFromPublication(t.Context(), &protos.RemoveTablesFromPublicationInput{
		FlowJobName: flowJobName,
		TablesToRemove: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".to_drop"},
		},
	})
	require.NoError(t, err)

	// Verify only "stay" remains
	rows, err := connector.conn.Query(t.Context(),
		"SELECT tablename FROM pg_publication_tables WHERE pubname=$1", pubName)
	require.NoError(t, err)
	remaining, err := pgx.CollectRows[string](rows, pgx.RowTo)
	require.NoError(t, err)
	require.Equal(t, []string{"stay"}, remaining)

	// Verify custom publication skips removal entirely
	customPub := "custom_pub_" + strings.ToLower(common.RandomString(6))
	createPublication(t, connector.conn, customPub)
	createTableInPublication(t, connector.conn, schema, "custom_stay", customPub)
	require.NoError(t, connector.RemoveTablesFromPublication(t.Context(), &protos.RemoveTablesFromPublicationInput{
		FlowJobName:     flowJobName,
		PublicationName: customPub,
		TablesToRemove: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".custom_stay"},
		},
	}))
	rows, err = connector.conn.Query(t.Context(),
		"SELECT tablename FROM pg_publication_tables WHERE pubname=$1", customPub)
	require.NoError(t, err)
	remaining, err = pgx.CollectRows[string](rows, pgx.RowTo)
	require.NoError(t, err)
	require.Equal(t, []string{"custom_stay"}, remaining)
}

func TestCheckSourceTablesExceptPublication(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, err := NewPostgresConnector(ctx, nil, internal.GetAncillaryPostgresConfigFromEnv())
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })
	version, err := connector.MajorVersion(ctx)
	require.NoError(t, err)
	if version < shared.POSTGRES_19 {
		t.Skip("FOR ALL TABLES EXCEPT needs Postgres 19")
	}

	schema := createSchema(t, connector.conn)
	_, err = connector.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.kept (id INT PRIMARY KEY);
		CREATE TABLE %[1]s."Excluded" (id INT PRIMARY KEY);
		CREATE TABLE %[1]s.excluded_parent (id INT) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.excluded_child PARTITION OF %[1]s.excluded_parent FOR VALUES FROM (0) TO (10)`, schema))
	require.NoError(t, err)
	pubName := "pub_except_" + strings.ToLower(common.RandomString(6))
	_, err = connector.conn.Exec(ctx, fmt.Sprintf(
		`CREATE PUBLICATION %s FOR ALL TABLES EXCEPT (TABLE %[2]s."Excluded", TABLE %[2]s.excluded_parent)`, pubName, schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = connector.conn.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+pubName)
	})

	check := func(tables ...string) error {
		qualified := make([]*common.QualifiedTable, 0, len(tables))
		mappings := make([]*protos.TableMapping, 0, len(tables))
		for _, table := range tables {
			qualified = append(qualified, &common.QualifiedTable{Namespace: schema, Table: table})
			mappings = append(mappings, &protos.TableMapping{SourceTableIdentifier: schema + "." + table})
		}
		return connector.CheckSourceTables(ctx, qualified, mappings, pubName, false)
	}

	require.NoError(t, check("kept"))

	err = check("kept", "Excluded", "excluded_parent", "excluded_child")
	notInPub, ok := errors.AsType[*common.TablesNotInPublicationError](err)
	require.True(t, ok, "expected TablesNotInPublicationError, got %v", err)
	require.Equal(t, pubName, notInPub.Publication)
	require.Equal(t, []common.QualifiedTable{
		{Namespace: schema, Table: "Excluded"},
		{Namespace: schema, Table: "excluded_parent"},
		{Namespace: schema, Table: "excluded_child"},
	}, notInPub.Tables)
}

func TestGetTableColumnAttributes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, err := NewPostgresConnector(ctx, nil, internal.GetAncillaryPostgresConfigFromEnv())
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })
	version, err := connector.MajorVersion(ctx)
	require.NoError(t, err)

	schema := createSchema(t, connector.conn)
	_, err = connector.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s."Published" (id INT PRIMARY KEY, doubled INT GENERATED ALWAYS AS (id * 2) STORED);
		CREATE TABLE %[1]s.unpublished (id INT);
		ALTER TABLE %[1]s.unpublished REPLICA IDENTITY FULL;
		CREATE UNLOGGED TABLE %[1]s.unlogged (id INT);
		CREATE TABLE %[1]s.parent (id INT) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.child PARTITION OF %[1]s.parent FOR VALUES FROM (0) TO (10)`, schema))
	require.NoError(t, err)
	pubName := "pub_attrs_" + strings.ToLower(common.RandomString(6))
	createPublication(t, connector.conn, pubName)
	_, err = connector.conn.Exec(ctx, fmt.Sprintf(`ALTER PUBLICATION %s ADD TABLE %[2]s."Published", %[2]s.parent`, pubName, schema))
	require.NoError(t, err)

	tables := []*common.QualifiedTable{
		{Namespace: schema, Table: "Published"},
		{Namespace: schema, Table: "unpublished"},
		{Namespace: schema, Table: "unlogged"},
		{Namespace: schema, Table: "parent"},
		{Namespace: schema, Table: "child"},
		{Namespace: schema, Table: "missing"},
	}
	attributes, err := pkg_pg.GetTableColumnAttributes(ctx, connector.conn, int32(version), pubName, tables)
	require.NoError(t, err)
	require.Equal(t, []pkg_pg.TableColumnAttributes{
		{
			Schema: schema, Table: "Published", Column: "doubled", TablePersistence: "p",
			IsGenerated: true, TableInPublication: true, ColumnInPublication: true,
		},
		{
			Schema: schema, Table: "Published", Column: "id", TablePersistence: "p",
			IsReplicaIdentity: true, TableInPublication: true, ColumnInPublication: true,
		},
		{
			Schema: schema, Table: "child", Column: "id", TablePersistence: "p",
			ColumnInPublication: true, TableIsPartition: true,
		},
		{
			Schema: schema, Table: "parent", Column: "id", TablePersistence: "p",
			TableInPublication: true, ColumnInPublication: true,
		},
		{
			Schema: schema, Table: "unlogged", Column: "id", TablePersistence: "u",
			ColumnInPublication: true,
		},
		{
			Schema: schema, Table: "unpublished", Column: "id", TablePersistence: "p",
			ColumnInPublication: true, TableHasReplicaIdentityFull: true,
		},
	}, attributes)

	withoutPublication, err := pkg_pg.GetTableColumnAttributes(ctx, connector.conn, int32(version), "", tables[1:2])
	require.NoError(t, err)
	require.Equal(t, []pkg_pg.TableColumnAttributes{{
		Schema: schema, Table: "unpublished", Column: "id", TablePersistence: "p",
		TableInPublication: true, ColumnInPublication: true, TableHasReplicaIdentityFull: true,
	}}, withoutPublication)
}
