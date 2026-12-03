//go:build tilt

package ddl

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// testDatabase creates a database of its own, because event triggers apply to a whole database
// and must not see DDL from tests running in parallel. It returns a superuser connection to it
// and a function that connects to it as another user.
func testDatabase(t *testing.T) (*pgx.Conn, string, func(user, password string) *pgx.Conn) {
	t.Helper()
	ctx := t.Context()
	cfg := internal.GetAncillaryPostgresConfigFromEnv()
	connect := func(user, password, database string) (*pgx.Conn, error) {
		return pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s",
			cfg.Host, cfg.Port, user, password, database))
	}
	base, err := connect(cfg.User, cfg.Password, cfg.Database)
	require.NoError(t, err)
	dbName := "ddlcap_" + strings.ToLower(common.RandomString(8))
	_, err = base.Exec(ctx, "CREATE DATABASE "+dbName)
	require.NoError(t, err)
	var opened []*pgx.Conn
	t.Cleanup(func() {
		ctx := context.WithoutCancel(ctx)
		for _, conn := range opened {
			_ = conn.Close(ctx)
		}
		_, err := base.Exec(ctx, "DROP DATABASE "+dbName+" WITH (FORCE)")
		require.NoError(t, err)
		_ = base.Close(ctx)
	})
	open := func(user, password string) *pgx.Conn {
		conn, err := connect(user, password, dbName)
		require.NoError(t, err)
		opened = append(opened, conn)
		return conn
	}
	return open(cfg.User, cfg.Password), dbName, open
}

// testRole creates a login role that is not a superuser; it is dropped after the test database.
func testRole(t *testing.T, conn *pgx.Conn, dbName string) string {
	t.Helper()
	ctx := t.Context()
	role := "ddlcap_user_" + strings.ToLower(common.RandomString(8))
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE ROLE %[1]s LOGIN PASSWORD 'ddlcap';
		GRANT CREATE ON DATABASE %[2]s TO %[1]s`, role, dbName))
	require.NoError(t, err)
	cfg := internal.GetAncillaryPostgresConfigFromEnv()
	t.Cleanup(func() {
		ctx := context.WithoutCancel(ctx)
		base, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s",
			cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database))
		if err == nil {
			_, _ = base.Exec(ctx, "DROP ROLE IF EXISTS "+role)
			_ = base.Close(ctx)
		}
	})
	return role
}

func countCaptureTriggers(t *testing.T, conn *pgx.Conn) int {
	t.Helper()
	var triggers int
	require.NoError(t, conn.QueryRow(t.Context(),
		`SELECT count(*) FROM pg_event_trigger WHERE evtname LIKE '\_peerdb\_ddl\_%'`).Scan(&triggers))
	return triggers
}

func captureSchemaExists(t *testing.T, conn *pgx.Conn) bool {
	t.Helper()
	var exists bool
	require.NoError(t, conn.QueryRow(t.Context(),
		`SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = '_peerdb_ddl')`).Scan(&exists))
	return exists
}

// testFlowName is unique per test.
func testFlowName(t *testing.T, name string) string {
	t.Helper()
	return name + "_" + strings.ToLower(common.RandomString(8))
}

func TestCaptureLifecycle(t *testing.T) {
	ctx := t.Context()
	conn, _, _ := testDatabase(t)
	mirrorA, mirrorB := testFlowName(t, "mirror_a"), testFlowName(t, "mirror_b")

	_, err := conn.Exec(ctx, `CREATE SCHEMA s; CREATE TABLE s.t (id int PRIMARY KEY, a text);
		CREATE PUBLICATION pa FOR TABLE s.t; CREATE PUBLICATION everything FOR ALL TABLES`)
	require.NoError(t, err)
	require.NoError(t, CheckPrerequisites(ctx, conn, mirrorA, "pa", []string{"s.t"}))
	require.False(t, captureSchemaExists(t, conn), "the check installs nothing")

	// installing twice and for a second mirror is fine
	require.NoError(t, Install(ctx, conn, mirrorA, "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, conn, mirrorA, "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, conn, mirrorB, "pa", []string{"s.t"}))
	require.NoError(t, TrackTables(ctx, conn, mirrorA, []string{"s.t"}))

	// nothing capture stores is published, even by FOR ALL TABLES
	var published int
	require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM pg_publication_tables WHERE schemaname = '_peerdb_ddl'`).
		Scan(&published))
	require.Zero(t, published)

	// a crash empties the UNLOGGED registry: the next pull registers again
	_, err = conn.Exec(ctx, `TRUNCATE _peerdb_ddl.mirrors`)
	require.NoError(t, err)
	require.NoError(t, EnsureRegistered(ctx, conn, mirrorA))
	registered, err := isRegistered(ctx, conn, mirrorA)
	require.NoError(t, err)
	require.True(t, registered)

	// mirror B has not pulled since the "crash": an unknown registry removes nothing
	require.NoError(t, Uninstall(ctx, conn, mirrorB))
	require.Equal(t, 3, countCaptureTriggers(t, conn))
	require.NoError(t, EnsureRegistered(ctx, conn, mirrorB))

	// capture stays installed until the last mirror is gone
	require.NoError(t, Uninstall(ctx, conn, mirrorA))
	require.Equal(t, 3, countCaptureTriggers(t, conn))
	require.NoError(t, Uninstall(ctx, conn, mirrorB))
	require.Equal(t, 0, countCaptureTriggers(t, conn))
	require.False(t, captureSchemaExists(t, conn))

	// and removing it again is a no-op
	require.NoError(t, Uninstall(ctx, conn, mirrorB))
	_, err = conn.Exec(ctx, `ALTER TABLE s.t ADD COLUMN c int`)
	require.NoError(t, err)
}

func TestCapturePrerequisites(t *testing.T) {
	ctx := t.Context()
	conn, dbName, open := testDatabase(t)
	mirrorA, mirrorB := testFlowName(t, "mirror_a"), testFlowName(t, "mirror_b")
	_, err := conn.Exec(ctx, `CREATE SCHEMA s; CREATE TABLE s.t (id int PRIMARY KEY);
		CREATE PUBLICATION pa FOR TABLE s.t`)
	require.NoError(t, err)

	// a user that may create schemas but not event triggers is refused, with what to do about it
	role := testRole(t, conn, dbName)
	_, err = conn.Exec(ctx, "GRANT USAGE ON SCHEMA s TO "+role)
	require.NoError(t, err)
	plain := open(role, "ddlcap")
	err = CheckPrerequisites(ctx, plain, mirrorA, "pa", []string{"s.t"})
	require.ErrorContains(t, err, "superuser")
	require.ErrorContains(t, err, "DDL capture script")
	require.False(t, captureSchemaExists(t, conn))

	// once a superuser installed it, that user still cannot take it over
	require.NoError(t, Install(ctx, conn, mirrorA, "pa", []string{"s.t"}))
	err = CheckPrerequisites(ctx, plain, mirrorB, "pa", []string{"s.t"})
	require.ErrorContains(t, err, "superuser")
	require.NoError(t, CheckPrerequisites(ctx, conn, mirrorB, "pa", []string{"s.t"}))

	// only PeerDB's roles can switch capture off: the plain role's DDL is still captured
	_, err = conn.Exec(ctx, "CREATE SCHEMA own AUTHORIZATION "+role)
	require.NoError(t, err)
	lastDDL := func() string {
		var xid string
		require.NoError(t, conn.QueryRow(ctx, `SELECT xid::text FROM _peerdb_ddl.last_ddl
			WHERE classid = 'pg_class'::regclass AND objid = 'own.t'::regclass`).Scan(&xid))
		return xid
	}
	_, err = plain.Exec(ctx, `CREATE TABLE own.t (id int)`)
	require.NoError(t, err)
	created := lastDDL()
	_, err = plain.Exec(ctx, `SET peerdb.skip_ddl_capture = on; ALTER TABLE own.t ADD COLUMN x int`)
	require.NoError(t, err)
	require.NotEqual(t, created, lastDDL(), "the ALTER was captured")
}

// a superuser runs the user install script for a user that is not one, and PeerDB uses it as that user
func TestCaptureUserManaged(t *testing.T) {
	ctx := t.Context()
	conn, dbName, open := testDatabase(t)
	mirror := testFlowName(t, "mirror_a")
	role := testRole(t, conn, dbName)
	_, err := conn.Exec(ctx, "CREATE SCHEMA s AUTHORIZATION "+role)
	require.NoError(t, err)

	runScript := func() {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, UserInstallSQL(role))
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
	}
	runScript()

	u := open(role, "ddlcap")
	_, err = u.Exec(ctx, `CREATE TABLE s.t (id int PRIMARY KEY, a text); CREATE PUBLICATION pa FOR TABLE s.t`)
	require.NoError(t, err)

	installed, err := Installation(ctx, u)
	require.NoError(t, err)
	require.True(t, installed.UserManaged)
	require.Equal(t, int32(Version), installed.Version)
	require.NoError(t, OutdatedNotice(installed))

	require.NoError(t, CheckPrerequisites(ctx, u, mirror, "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, u, mirror, "pa", []string{"s.t"}))
	require.NoError(t, TrackTables(ctx, u, mirror, []string{"s.t"}))
	require.NoError(t, EnsureRegistered(ctx, u, mirror))

	// the user's own DDL is captured by the superuser's SECURITY DEFINER trigger
	_, err = u.Exec(ctx, `ALTER TABLE s.t RENAME COLUMN a TO b`)
	require.NoError(t, err)
	// the user is one of PeerDB's roles, so it may switch capture off; others may not
	var roles []string
	require.NoError(t, conn.QueryRow(ctx, `SELECT _peerdb_ddl.peerdb_roles()`).Scan(&roles))
	require.Equal(t, []string{role}, roles)

	// running the script again (an upgrade) is fine
	runScript()

	// dropping the mirror leaves the user's installation as it is
	require.NoError(t, Uninstall(ctx, u, mirror))
	require.Equal(t, 3, countCaptureTriggers(t, conn))
}
