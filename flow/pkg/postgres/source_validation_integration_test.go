//go:build tilt

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
)

const insufficientPrivilege = "42501"

func init() {
	testutil.LoadEnv()
}

func connectPostgres(t *testing.T, user string, password string) *pgx.Conn {
	t.Helper()
	config, err := pgx.ParseConfig("")
	require.NoError(t, err)
	config.Host = testutil.PostgresTestHost()
	config.Port = testutil.PostgresTestPort()
	config.Database = testutil.PostgresTestDatabase()
	config.User = user
	config.Password = password

	conn, err := pgx.ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(context.Background()); err != nil {
			t.Logf("postgres connection close failed: %v", err)
		}
	})
	return conn
}

func connectPostgresSuperuser(t *testing.T) (*pgx.Conn, int32) {
	t.Helper()
	conn := connectPostgres(t, testutil.PostgresTestUser(), testutil.PostgresTestPassword())
	var serverVersion int32
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT current_setting('server_version_num')::INTEGER").Scan(&serverVersion))
	return conn, serverVersion
}

// createTestPublication creates a publication with a random name, and drops it on cleanup.
func createTestPublication(t *testing.T, conn *pgx.Conn, definition string) string {
	t.Helper()
	pubName := "pub_validate_" + strings.ToLower(common.RandomString(8))
	_, err := conn.Exec(t.Context(), "CREATE PUBLICATION "+pubName+" "+definition)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+pubName); err != nil {
			t.Logf("drop test publication %s failed: %v", pubName, err)
		}
	})
	return pubName
}

func validateSourceTables(
	t *testing.T, conn *pgx.Conn, serverVersion int32, pubName string, cdc bool, tables ...SourceTable,
) ([][]string, error) {
	t.Helper()
	return ValidateSourceTables(t.Context(), conn, serverVersion, SourceTablesConfig{Tables: tables, Publication: pubName, CDC: cdc})
}

func requireValid(
	t *testing.T, conn *pgx.Conn, serverVersion int32, expectedColumns [][]string, pubName string, cdc bool, tables ...SourceTable,
) {
	t.Helper()
	selectedColumns, err := validateSourceTables(t, conn, serverVersion, pubName, cdc, tables...)
	require.NoError(t, err)
	require.Equal(t, expectedColumns, selectedColumns)
}

func requireRuleError(
	t *testing.T, conn *pgx.Conn, serverVersion int32, kind SourceValidationErrorKind, column string, pubName string, cdc bool,
	table SourceTable,
) {
	t.Helper()
	_, err := validateSourceTables(t, conn, serverVersion, pubName, cdc, table)
	require.Equal(t, &SourceValidationError{Kind: kind, Table: table.Table, Column: column, Publication: pubName}, err)
}

func requirePermissionError(t *testing.T, err error, kind SourceValidationErrorKind, table common.QualifiedTable, message string) {
	t.Helper()
	validationErr, ok := errors.AsType[*SourceValidationError](err)
	require.True(t, ok, "expected SourceValidationError, got %v", err)
	require.Equal(t, kind, validationErr.Kind)
	require.Equal(t, table, validationErr.Table)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "expected PgError, got %v", err)
	require.Equal(t, insufficientPrivilege, pgErr.Code)
	require.Equal(t, message, pgErr.Message)
}

func TestGetTableColumnAttributes(t *testing.T) {
	t.Parallel()
	conn, serverVersion := connectPostgresSuperuser(t)

	schema := testutil.PostgresTestSchemaName("attributes")
	testutil.CreatePostgresTestSchema(t, conn, schema)

	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %[1]s."Published" (id INT PRIMARY KEY, doubled INT GENERATED ALWAYS AS (id * 2) STORED);
		CREATE TABLE %[1]s.unpublished (id INT);
		ALTER TABLE %[1]s.unpublished REPLICA IDENTITY FULL;
		CREATE UNLOGGED TABLE %[1]s.unlogged (id INT);
		CREATE TABLE %[1]s.parent (id INT) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.child PARTITION OF %[1]s.parent FOR VALUES FROM (0) TO (10)`, schema))
	require.NoError(t, err)
	pubName := createTestPublication(t, conn, fmt.Sprintf(`FOR TABLE %[1]s."Published", %[1]s.parent`, schema))

	tables := []*common.QualifiedTable{
		{Namespace: schema, Table: "Published"},
		{Namespace: schema, Table: "unpublished"},
		{Namespace: schema, Table: "unlogged"},
		{Namespace: schema, Table: "parent"},
		{Namespace: schema, Table: "child"},
		{Namespace: schema, Table: "missing"},
	}
	attributes, err := GetTableColumnAttributes(t.Context(), conn, serverVersion, pubName, tables)
	require.NoError(t, err)
	require.Equal(t, []TableColumnAttributes{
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
			TableInPublication: true, ColumnInPublication: true, TableIsPartitioned: true,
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

	withoutPublication, err := GetTableColumnAttributes(t.Context(), conn, serverVersion, "", tables[1:2])
	require.NoError(t, err)
	require.Equal(t, []TableColumnAttributes{{
		Schema: schema, Table: "unpublished", Column: "id", TablePersistence: "p",
		TableInPublication: true, ColumnInPublication: true, TableHasReplicaIdentityFull: true,
	}}, withoutPublication)
}

func TestValidateSourceTablesTableRules(t *testing.T) {
	t.Parallel()
	conn, serverVersion := connectPostgresSuperuser(t)

	schema := testutil.PostgresTestSchemaName("validate_tables")
	testutil.CreatePostgresTestSchema(t, conn, schema)

	exec := func(sql string) {
		t.Helper()
		_, err := conn.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	table := func(name string) SourceTable {
		return SourceTable{Table: common.QualifiedTable{Namespace: schema, Table: name}}
	}

	exec(fmt.Sprintf(`
		CREATE TABLE %[1]s.keyed (id INT PRIMARY KEY, name TEXT);
		CREATE TABLE %[1]s."Mixed" ("Id" INT PRIMARY KEY);
		CREATE UNLOGGED TABLE %[1]s.unlogged (id INT PRIMARY KEY);
		CREATE TABLE %[1]s.parent (id INT PRIMARY KEY) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.child PARTITION OF %[1]s.parent FOR VALUES FROM (0) TO (10)`, schema))

	selectedColumns, err := validateSourceTables(t, conn, serverVersion, "", true)
	require.NoError(t, err)
	require.Nil(t, selectedColumns)

	requireValid(t, conn, serverVersion, [][]string{{"id", "name"}, {"Id"}}, "", true, table("keyed"), table("Mixed"))
	requireValid(t, conn, serverVersion, [][]string{{"id"}}, "", false, table("parent"))
	if serverVersion >= postgres13 {
		// before PG 13 a partitioned table cannot be added to a publication, so creating one for it fails
		requireValid(t, conn, serverVersion, [][]string{{"id"}}, "", true, table("parent"))
	}

	_, err = validateSourceTables(t, conn, serverVersion, "", true, table("missing_a"), table("keyed"), table("missing_b"))
	require.Equal(t,
		common.NewSourceTablesMissingError([]common.QualifiedTable{table("missing_a").Table, table("missing_b").Table}), err)

	requireRuleError(t, conn, serverVersion, TableUnlogged, "", "", true, table("unlogged"))
	requireRuleError(t, conn, serverVersion, TableIsPartition, "", "", true, table("child"))
	requireRuleError(t, conn, serverVersion, TableIsSystemCatalog, "", "", false,
		SourceTable{Table: common.QualifiedTable{Namespace: "pg_catalog", Table: "pg_namespace"}})

	// More tables than one attributes query takes, so they span several queries of the batch.
	const tableCount = 130
	var createTables strings.Builder
	tables := make([]SourceTable, 0, tableCount)
	expectedColumns := make([][]string, 0, tableCount)
	for i := range tableCount {
		name := fmt.Sprintf("bulk_%d", i)
		fmt.Fprintf(&createTables, "CREATE TABLE %s.%s (id INT PRIMARY KEY, value_%d TEXT);", schema, name, i)
		tables = append(tables, table(name))
		expectedColumns = append(expectedColumns, []string{"id", fmt.Sprintf("value_%d", i)})
	}
	exec(createTables.String())
	requireValid(t, conn, serverVersion, expectedColumns, "", true, tables...)
}

func TestValidateSourceTablesColumnRules(t *testing.T) {
	t.Parallel()
	conn, serverVersion := connectPostgresSuperuser(t)

	schema := testutil.PostgresTestSchemaName("validate_columns")
	testutil.CreatePostgresTestSchema(t, conn, schema)

	table := func(name string, excludedColumns ...string) SourceTable {
		return SourceTable{Table: common.QualifiedTable{Namespace: schema, Table: name}, ExcludedColumns: excludedColumns}
	}

	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %[1]s.keyless (id INT, c1 TEXT, c2 TEXT);
		CREATE TABLE %[1]s.keyed (id INT PRIMARY KEY, name TEXT);
		CREATE TABLE %[1]s.full_identity (id INT, name TEXT);
		ALTER TABLE %[1]s.full_identity REPLICA IDENTITY FULL;
		CREATE TABLE %[1]s.index_identity (id INT NOT NULL, name TEXT);
		CREATE UNIQUE INDEX index_identity_id ON %[1]s.index_identity (id);
		ALTER TABLE %[1]s.index_identity REPLICA IDENTITY USING INDEX index_identity_id;
		CREATE TABLE %[1]s.generated_key (id INT, hash TEXT GENERATED ALWAYS AS (md5(id::TEXT)) STORED, PRIMARY KEY (id, hash));
		CREATE TABLE %[1]s.parent (id INT, name TEXT, created_at TIMESTAMP NOT NULL, PRIMARY KEY (created_at, id))
			PARTITION BY RANGE (created_at);
		CREATE TABLE %[1]s.parent_keyless (id INT, created_at TIMESTAMP NOT NULL) PARTITION BY RANGE (created_at)`, schema))
	require.NoError(t, err)

	// A column can be excluded before it exists.
	requireValid(t, conn, serverVersion, [][]string{{"c1", "c2", "id"}}, "", false, table("keyless"))
	requireValid(t, conn, serverVersion, [][]string{{"c1", "id"}}, "", false, table("keyless", "c2"))
	requireValid(t, conn, serverVersion, [][]string{{"c2"}}, "", false, table("keyless", "id", "c1"))
	requireValid(t, conn, serverVersion, [][]string{{"c1", "c2", "id"}}, "", false, table("keyless", "added_later"))
	requireValid(t, conn, serverVersion, [][]string{{"c2", "id"}}, "", false, table("keyless", "c1", "added_later"))
	requireRuleError(t, conn, serverVersion, NoSelectedColumns, "", "", false, table("keyless", "id", "c1", "c2"))
	requireRuleError(t, conn, serverVersion, NoSelectedColumns, "", "", false, table("keyless", "id", "c1", "c2", "added_later"))

	requireRuleError(t, conn, serverVersion, NoReplicaIdentity, "", "", true, table("keyless"))
	requireRuleError(t, conn, serverVersion, NoReplicaIdentity, "", "", true, table("parent_keyless"))
	requireValid(t, conn, serverVersion, [][]string{{"created_at", "id"}}, "", false, table("parent_keyless"))
	requireValid(t, conn, serverVersion, [][]string{{"id"}, {"id"}, {"id"}}, "", true,
		table("keyed", "name"), table("full_identity", "name"), table("index_identity", "name"))

	requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnExcluded, "id", "", false, table("keyed", "id"))
	requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnExcluded, "id", "", true, table("keyed", "id"))
	requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnExcluded, "id", "", true, table("index_identity", "id"))
	requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnExcluded, "created_at", "", false, table("parent", "created_at"))
	requireValid(t, conn, serverVersion, [][]string{{"created_at", "id"}}, "", false, table("parent", "name"))
	requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnGenerated, "hash", "", true, table("generated_key"))
}

func TestValidateSourceTablesPublicationRules(t *testing.T) {
	t.Parallel()
	conn, serverVersion := connectPostgresSuperuser(t)

	schema := testutil.PostgresTestSchemaName("validate_publication")
	testutil.CreatePostgresTestSchema(t, conn, schema)

	table := func(name string, excludedColumns ...string) SourceTable {
		return SourceTable{Table: common.QualifiedTable{Namespace: schema, Table: name}, ExcludedColumns: excludedColumns}
	}
	publication := func(definition string) string {
		t.Helper()
		return createTestPublication(t, conn, fmt.Sprintf(definition, schema))
	}

	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %[1]s.keyed (id INT PRIMARY KEY, name TEXT);
		CREATE TABLE %[1]s.other (id INT PRIMARY KEY);
		CREATE TABLE %[1]s.composite (id1 INT, id2 INT, name TEXT, PRIMARY KEY (id1, id2));
		CREATE TABLE %[1]s.parent (id INT PRIMARY KEY) PARTITION BY RANGE (id)`, schema))
	require.NoError(t, err)

	missingPub := "pub_missing_" + strings.ToLower(common.RandomString(8))
	_, err = validateSourceTables(t, conn, serverVersion, missingPub, true, table("keyed"))
	require.Equal(t, &SourceValidationError{Kind: PublicationMissing, Publication: missingPub}, err)

	tablePub := publication("FOR TABLE %[1]s.keyed, %[1]s.composite")
	requireValid(t, conn, serverVersion, [][]string{{"id", "name"}, {"id1", "id2", "name"}}, tablePub, true,
		table("keyed"), table("composite"))
	// A named publication is checked whether or not the mirror does CDC.
	for _, cdc := range []bool{true, false} {
		_, err = validateSourceTables(t, conn, serverVersion, tablePub, cdc, table("other"), table("keyed"), table("parent"))
		require.Equal(t,
			common.NewTablesNotInPublicationError(tablePub, []common.QualifiedTable{table("other").Table, table("parent").Table}), err)
	}

	allTablesPub := createTestPublication(t, conn, "FOR ALL TABLES")
	requireValid(t, conn, serverVersion, [][]string{{"id", "name"}, {"id"}}, allTablesPub, true, table("keyed"), table("other"))

	if serverVersion >= postgres13 {
		requireRuleError(t, conn, serverVersion, PartitionedTableNotPublishedViaRoot, "", allTablesPub, true, table("parent"))
		parentPub := publication("FOR TABLE %[1]s.parent")
		requireRuleError(t, conn, serverVersion, PartitionedTableNotPublishedViaRoot, "", parentPub, true, table("parent"))
		_, err = conn.Exec(t.Context(), "ALTER PUBLICATION "+parentPub+" SET (publish_via_partition_root = true)")
		require.NoError(t, err)
		requireValid(t, conn, serverVersion, [][]string{{"id"}}, parentPub, true, table("parent"))
	}

	if serverVersion >= postgres15 {
		schemaPub := publication("FOR TABLES IN SCHEMA %[1]s WITH (publish_via_partition_root = true)")
		requireValid(t, conn, serverVersion, [][]string{{"id", "name"}, {"id"}}, schemaPub, true, table("keyed"), table("parent"))

		withoutKeyPub := publication("FOR TABLE %[1]s.composite (id1, name)")
		requireRuleError(t, conn, serverVersion, ReplicaIdentityColumnNotInPublication, "id2", withoutKeyPub, true, table("composite"))
		withoutNamePub := publication("FOR TABLE %[1]s.composite (id1, id2)")
		requireRuleError(t, conn, serverVersion, ColumnNotInPublication, "name", withoutNamePub, true, table("composite"))
		requireValid(t, conn, serverVersion, [][]string{{"id1", "id2"}}, withoutNamePub, true, table("composite", "name"))
		requireValid(t, conn, serverVersion, [][]string{{"id1", "id2"}}, withoutNamePub, true,
			table("composite", "name", "added_later"))
	}
}

func TestValidateSourceTablesPermissions(t *testing.T) {
	t.Parallel()
	conn, serverVersion := connectPostgresSuperuser(t)

	schema := testutil.PostgresTestSchemaName("validate_permissions")
	testutil.CreatePostgresTestSchema(t, conn, schema)

	exec := func(sql string) {
		t.Helper()
		_, err := conn.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	guarded := func(excludedColumns ...string) SourceTable {
		return SourceTable{Table: common.QualifiedTable{Namespace: schema, Table: "guarded"}, ExcludedColumns: excludedColumns}
	}

	var database string
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT current_database()").Scan(&database))
	role := "role_validate_" + strings.ToLower(common.RandomString(8))
	exec(fmt.Sprintf(`
		CREATE TABLE %[1]s.guarded (id INT PRIMARY KEY, name TEXT);
		CREATE ROLE %[2]s LOGIN PASSWORD '%[2]s';
		GRANT USAGE ON SCHEMA %[1]s TO %[2]s`, schema, role))
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), fmt.Sprintf(
			"REVOKE ALL ON DATABASE %[2]s FROM %[1]s; DROP OWNED BY %[1]s; DROP ROLE %[1]s", role, common.QuoteIdentifier(database),
		)); err != nil {
			t.Logf("drop test role %s failed: %v", role, err)
		}
	})
	unprivileged := connectPostgres(t, role, role)

	_, err := validateSourceTables(t, unprivileged, serverVersion, "", false, guarded())
	requirePermissionError(t, err, SelectFailed, guarded().Table, "permission denied for table guarded")

	// With a grant on one column, validation passes once the other column is excluded.
	exec(fmt.Sprintf("GRANT SELECT (id) ON TABLE %s.guarded TO %s", schema, role))
	_, err = validateSourceTables(t, unprivileged, serverVersion, "", false, guarded())
	requirePermissionError(t, err, SelectFailed, guarded().Table, "permission denied for table guarded")
	requireValid(t, unprivileged, serverVersion, [][]string{{"id"}}, "", false, guarded("name"))
	requireValid(t, unprivileged, serverVersion, [][]string{{"id"}}, "", false, guarded("name", "added_later"))

	// CDC without a publication needs one created: that takes CREATE on the database and ownership of the table.
	_, err = validateSourceTables(t, unprivileged, serverVersion, "", true, guarded("name"))
	requirePermissionError(t, err, PublicationCreateFailed, common.QualifiedTable{}, "permission denied for database "+database)

	exec(fmt.Sprintf("GRANT CREATE ON DATABASE %s TO %s", common.QuoteIdentifier(database), role))
	_, err = validateSourceTables(t, unprivileged, serverVersion, "", true, guarded("name"))
	requirePermissionError(t, err, PublicationCreateFailed, common.QualifiedTable{}, "must be owner of table guarded")

	exec(fmt.Sprintf("ALTER TABLE %s.guarded OWNER TO %s", schema, role))
	requireValid(t, unprivileged, serverVersion, [][]string{{"id", "name"}}, "", true, guarded())

	var leftoverPublications int
	require.NoError(t, conn.QueryRow(t.Context(), `
		SELECT count(*) FROM pg_publication_rel pr
		JOIN pg_class c ON c.oid = pr.prrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1`, schema).Scan(&leftoverPublications))
	require.Zero(t, leftoverPublications)
}
