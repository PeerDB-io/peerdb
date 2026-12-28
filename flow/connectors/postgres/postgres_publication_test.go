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
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func createSchema(t *testing.T, conn *pgx.Conn) string {
	t.Helper()
	schema := "pub_" + strings.ToLower(common.RandomString(8))
	_, err := conn.Exec(t.Context(), "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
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

func TestCreateAndCleanupPublicationQuotedName(t *testing.T) {
	t.Parallel()
	connector, err := NewPostgresConnector(t.Context(), nil, internal.GetCatalogPostgresConfigFromEnv(t.Context()))
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })

	schema := createSchema(t, connector.conn)
	_, err = connector.conn.Exec(t.Context(), fmt.Sprintf("CREATE TABLE %s.t (id INT PRIMARY KEY)", schema))
	require.NoError(t, err)

	flowJobName := `Quoted_'"_` + strings.ToLower(common.RandomString(6))
	pubName := GetDefaultPublicationName(flowJobName)
	t.Cleanup(func() {
		_, _ = connector.conn.Exec(t.Context(), "DROP PUBLICATION IF EXISTS "+common.QuoteIdentifier(pubName))
	})

	require.NoError(t, connector.CreatePublication(t.Context(), []string{schema + ".t"}, pubName))
	rows, err := connector.conn.Query(t.Context(),
		"SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname=$1", pubName)
	require.NoError(t, err)
	tables, err := pgx.CollectRows[string](rows, pgx.RowTo)
	require.NoError(t, err)
	require.Equal(t, []string{schema + ".t"}, tables)

	require.NoError(t, connector.PullFlowCleanup(t.Context(), flowJobName))
	var exists bool
	require.NoError(t, connector.conn.QueryRow(t.Context(),
		"SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)", pubName).Scan(&exists))
	require.False(t, exists)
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

func TestSourceTableMetadataProbesUseOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	cfg := internal.GetAncillaryPostgresConfigFromEnv()
	connector, err := NewPostgresConnector(ctx, nil, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })
	schema := createSchema(t, connector.conn)
	locker, err := NewPostgresConnector(ctx, nil, cfg)
	require.NoError(t, err)
	defer locker.Close()

	_, err = connector.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.inh_parent (id INT PRIMARY KEY, body TEXT, secret TEXT);
		CREATE TABLE %[1]s.inh_child (extra TEXT) INHERITS (%[1]s.inh_parent);
		CREATE TABLE %[1]s.part_parent (id INT PRIMARY KEY, body TEXT) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.part_child PARTITION OF %[1]s.part_parent FOR VALUES FROM (0) TO (100);
		CREATE TABLE %[1]s."MixedCase" (id INT PRIMARY KEY, "ColA" TEXT);
		CREATE VIEW %[1]s.simple_view AS SELECT id, body FROM %[1]s.inh_parent;
		CREATE MATERIALIZED VIEW %[1]s.simple_matview AS SELECT id, body FROM %[1]s.inh_parent;
	`, schema))
	require.NoError(t, err)

	_, err = connector.conn.Exec(ctx, "SET lock_timeout = '1s'")
	require.NoError(t, err)

	check := func(name string, exclude ...string) error {
		return connector.CheckSourceTables(ctx,
			[]*common.QualifiedTable{{Namespace: schema, Table: name}},
			[]*protos.TableMapping{{SourceTableIdentifier: schema + "." + name, Exclude: exclude}}, "", true, nil)
	}

	for _, tc := range []struct {
		parent, child string
		exclude       []string
	}{
		{"inh_parent", "inh_child", []string{"secret"}},
		{"part_parent", "part_child", nil},
	} {
		t.Run(tc.parent, func(t *testing.T) {
			tx, err := locker.conn.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.Background()) }()

			// A recursive LIMIT 0 would still take AccessShareLock on this child.
			_, err = tx.Exec(ctx, fmt.Sprintf("LOCK TABLE %s.%s IN ACCESS EXCLUSIVE MODE", schema, tc.child))
			require.NoError(t, err)
			require.NoError(t, check(tc.parent, tc.exclude...))
			tm := &protos.TableMapping{SourceTableIdentifier: schema + "." + tc.parent, Exclude: tc.exclude}
			schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q, []*protos.TableMapping{tm})
			require.NoError(t, err)
			got := schemas[tm.SourceTableIdentifier]
			require.NotNil(t, got)
			require.Len(t, got.Columns, 2)
			require.Equal(t, "id", got.Columns[0].Name)
			require.Equal(t, "body", got.Columns[1].Name)
		})
	}

	require.NoError(t, check("simple_view"))
	require.NoError(t, check("simple_matview"))
	require.NoError(t, check("MixedCase"))
	require.Equal(t, common.NewSourceTablesMissingError([]common.QualifiedTable{
		{Namespace: schema, Table: "missing"},
	}), check("missing"))
}

func TestCheckSourceTablesExceptPublication(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, err := NewPostgresConnector(ctx, nil, internal.GetAncillaryPostgresConfigFromEnv())
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })
	version, err := connector.MajorVersion(ctx)
	require.NoError(t, err)
	if version < pkg_pg.POSTGRES_19 {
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
		return connector.CheckSourceTables(ctx, qualified, mappings, pubName, false, nil)
	}

	require.NoError(t, check("kept"))

	// PG 19 stores exclusions in pg_publication_rel. An exclusion row must not count as membership.
	err = connector.AddTablesToReplication(ctx, &protos.AddTablesToReplicationInput{
		PublicationName:  pubName,
		AdditionalTables: []*protos.TableMapping{{SourceTableIdentifier: schema + ".Excluded"}},
	})
	require.Equal(t, exceptions.NewTablesNotInPublicationError([]string{schema + ".Excluded"}, pubName), err)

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

func TestPublicationMembershipFastPath(t *testing.T) {
	// Keep FOR ALL TABLES and the temporary view local to this transaction.
	ctx := t.Context()
	connector, err := NewPostgresConnector(ctx, nil, internal.GetAncillaryPostgresConfigFromEnv())
	require.NoError(t, err)
	defer connector.Close()
	tx, err := connector.conn.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()

	schema := "pub_" + strings.ToLower(common.RandomString(8))
	exec := func(ddl string) {
		t.Helper()
		_, err := tx.Exec(ctx, fmt.Sprintf(ddl, schema))
		require.NoError(t, err)
	}
	exec(`
		CREATE SCHEMA %[1]s;
		CREATE TABLE %[1]s.plain (id int PRIMARY KEY);
		CREATE TABLE %[1]s."MixedCase" (id int PRIMARY KEY);
		CREATE TABLE %[1]s.unlisted (id int PRIMARY KEY);
		CREATE TABLE %[1]s.part (id int PRIMARY KEY) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.leaf PARTITION OF %[1]s.part DEFAULT;
		CREATE PUBLICATION %[1]s FOR TABLE %[1]s.plain, %[1]s."MixedCase";
		CREATE TEMP VIEW pg_publication_tables AS SELECT * FROM pg_catalog.pg_publication_tables WHERE false`)

	check := func(pub string, explicit bool, missing string, names ...string) {
		t.Helper()
		var tables []*common.QualifiedTable
		var mappings []*protos.TableMapping
		for _, name := range names {
			tables = append(tables, &common.QualifiedTable{Namespace: schema, Table: name})
			mappings = append(mappings, &protos.TableMapping{SourceTableIdentifier: schema + "." + name})
		}
		ok, err := connector.allTablesExplicitlyInPublication(ctx, pub, tables)
		require.NoError(t, err)
		require.Equal(t, explicit, ok)
		validateErr := connector.CheckSourceTables(ctx, tables, mappings, pub, false, nil)
		var addErr error
		for range 30 {
			savepoint, err := tx.Begin(ctx)
			require.NoError(t, err)
			addErr = connector.AddTablesToReplication(ctx, &protos.AddTablesToReplicationInput{
				PublicationName: pub, AdditionalTables: mappings,
			})
			require.NoError(t, savepoint.Rollback(ctx))
			// FOR ALL TABLES can fail on tables that other tests drop, fixed in Postgres 16.15, 17.11 and 18.6
			// https://github.com/postgres/postgres/commit/63e7a0d2c3
			if addErr == nil || !strings.Contains(addErr.Error(), "could not open relation with OID") {
				break
			}
		}
		if missing == "" {
			require.NoError(t, validateErr)
			require.NoError(t, addErr)
			return
		}
		if pub == schema+"_unknown" {
			require.EqualError(t, validateErr, "publication does not exist: "+pub)
		} else {
			want := common.NewTablesNotInPublicationError(pub, []common.QualifiedTable{{Namespace: schema, Table: missing}})
			require.Equal(t, want, validateErr)
		}
		require.Equal(t, exceptions.NewTablesNotInPublicationError([]string{schema + "." + missing}, pub), addErr)
	}

	// Both callers must succeed even with an empty view shadowing the expensive fallback.
	check(schema, true, "", "plain", "MixedCase", "plain")
	_, err = tx.Exec(ctx, "DROP VIEW pg_temp.pg_publication_tables")
	require.NoError(t, err)
	// The fallback concatenates schema and table names, so a dotted name could otherwise appear to match.
	exec(`CREATE TABLE %[1]s."with.dot" (id int); ALTER PUBLICATION %[1]s ADD TABLE %[1]s."with.dot"`)
	err = connector.AddTablesToReplication(ctx, &protos.AddTablesToReplicationInput{
		PublicationName: schema,
		AdditionalTables: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".plain"},
			{SourceTableIdentifier: schema + ".with.dot"},
		},
	})
	require.EqualError(t, err, "invalid table name: "+schema+".with.dot")

	check(schema, false, "unlisted", "plain", "unlisted")
	check(schema+"_unknown", false, "plain", "plain")

	version, err := connector.MajorVersion(ctx)
	require.NoError(t, err)
	if version >= pkg_pg.POSTGRES_13 {
		// Even an explicitly listed leaf may be absent from the view when publishing via the root.
		exec("CREATE PUBLICATION %[1]s_part FOR TABLE %[1]s.part, %[1]s.leaf")
		check(schema+"_part", false, "", "leaf")
		check(schema+"_part", false, "part", "part")
		exec("ALTER PUBLICATION %[1]s_part SET (publish_via_partition_root = true)")
		check(schema+"_part", false, "", "part")
		check(schema+"_part", false, "leaf", "leaf")
	}
	if version >= pkg_pg.POSTGRES_15 {
		exec("CREATE PUBLICATION %[1]s_schema FOR TABLES IN SCHEMA %[1]s")
		check(schema+"_schema", false, "", "unlisted")
	}
	exec("CREATE PUBLICATION %s_all FOR ALL TABLES")
	check(schema+"_all", false, "", "plain")
}
