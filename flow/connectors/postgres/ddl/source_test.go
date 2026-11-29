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

func trackedColumns(t *testing.T, conn *pgx.Conn, table string) []string {
	t.Helper()
	var columns []string
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT array_agg(c->>'name' ORDER BY (c->>'attnum')::int)
		FROM _peerdb_ddl.object_state, jsonb_array_elements(state->'columns') c
		WHERE classid = 'pg_class'::regclass AND objid = $1::regclass`, table).Scan(&columns))
	return columns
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

func TestCaptureLifecycle(t *testing.T) {
	ctx := t.Context()
	conn, _, _ := testDatabase(t)

	_, err := conn.Exec(ctx, `CREATE SCHEMA s; CREATE TABLE s.t (id int PRIMARY KEY, a text);
		CREATE PUBLICATION pa FOR TABLE s.t`)
	require.NoError(t, err)
	require.NoError(t, CheckPrerequisites(ctx, conn, "mirror_a", "pa", []string{"s.t"}))

	// installing twice and for a second mirror is fine
	require.NoError(t, Install(ctx, conn, "mirror_a", "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, conn, "mirror_a", "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, conn, "mirror_b", "pa", []string{"s.t"}))
	require.Equal(t, []string{"id", "a"}, trackedColumns(t, conn, "s.t"))

	// the event trigger keeps the tracked state current
	_, err = conn.Exec(ctx, `ALTER TABLE s.t RENAME COLUMN a TO b`)
	require.NoError(t, err)
	require.Equal(t, []string{"id", "b"}, trackedColumns(t, conn, "s.t"))

	// tables added later are tracked when registered, unregistered mirrors are left alone
	_, err = conn.Exec(ctx, `CREATE TABLE s.u (id int PRIMARY KEY); CREATE TABLE s.v (id int PRIMARY KEY)`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `DELETE FROM _peerdb_ddl.object_state WHERE objid IN ('s.u'::regclass, 's.v'::regclass)`)
	require.NoError(t, err)
	require.NoError(t, TrackTables(ctx, conn, "mirror_a", []string{"s.u"}))
	require.NoError(t, TrackTables(ctx, conn, "not_a_mirror", []string{"s.v"}))
	var tracked int
	require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM _peerdb_ddl.object_state
		WHERE objid IN ('s.u'::regclass, 's.v'::regclass)`).Scan(&tracked))
	require.Equal(t, 1, tracked)

	// capture stays installed until the last mirror is gone
	require.NoError(t, Uninstall(ctx, conn, "mirror_a"))
	require.Equal(t, 3, countCaptureTriggers(t, conn))
	require.NoError(t, Uninstall(ctx, conn, "mirror_b"))
	require.Equal(t, 0, countCaptureTriggers(t, conn))
	require.False(t, captureSchemaExists(t, conn))

	// and removing it again is a no-op
	require.NoError(t, Uninstall(ctx, conn, "mirror_b"))
	_, err = conn.Exec(ctx, `ALTER TABLE s.t ADD COLUMN c int`)
	require.NoError(t, err)
}

func TestCapturePrerequisites(t *testing.T) {
	ctx := t.Context()
	conn, dbName, open := testDatabase(t)
	_, err := conn.Exec(ctx, `CREATE SCHEMA s; CREATE TABLE s.t (id int PRIMARY KEY);
		CREATE PUBLICATION pa FOR TABLE s.t`)
	require.NoError(t, err)

	// the check installs nothing
	require.NoError(t, CheckPrerequisites(ctx, conn, "mirror_a", "pa", []string{"s.t"}))
	require.False(t, captureSchemaExists(t, conn))

	// a user that may create schemas but not event triggers is refused, with what to do about it
	role := testRole(t, conn, dbName)
	_, err = conn.Exec(ctx, "GRANT USAGE ON SCHEMA s TO "+role)
	require.NoError(t, err)
	plain := open(role, "ddlcap")
	err = CheckPrerequisites(ctx, plain, "mirror_a", "pa", []string{"s.t"})
	require.ErrorContains(t, err, "superuser")
	require.ErrorContains(t, err, "DDL capture script")
	require.False(t, captureSchemaExists(t, conn))

	// once a superuser installed it, that user still cannot take it over
	require.NoError(t, Install(ctx, conn, "mirror_a", "pa", []string{"s.t"}))
	err = CheckPrerequisites(ctx, plain, "mirror_b", "pa", []string{"s.t"})
	require.ErrorContains(t, err, "superuser")
	require.NoError(t, CheckPrerequisites(ctx, conn, "mirror_b", "pa", []string{"s.t"}))
}

// a superuser runs the user install script for a user that is not one, and PeerDB uses it as that user
func TestCaptureUserManaged(t *testing.T) {
	ctx := t.Context()
	conn, dbName, open := testDatabase(t)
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

	require.NoError(t, CheckPrerequisites(ctx, u, "mirror_a", "pa", []string{"s.t"}))
	require.NoError(t, Install(ctx, u, "mirror_a", "pa", []string{"s.t"}))
	_, err = MessageKey(ctx, u)
	require.NoError(t, err)

	// the user's own DDL is captured by the superuser's SECURITY DEFINER trigger
	_, err = u.Exec(ctx, `ALTER TABLE s.t RENAME COLUMN a TO b`)
	require.NoError(t, err)
	require.Equal(t, []string{"id", "b"}, trackedColumns(t, conn, "s.t"))

	_, err = u.Exec(ctx, `CREATE TABLE s.u (id int PRIMARY KEY)`)
	require.NoError(t, err)
	require.NoError(t, TrackTables(ctx, u, "mirror_a", []string{"s.u"}))

	// running the script again (an upgrade) is fine
	runScript()

	// dropping the mirror leaves the user's installation as it is
	require.NoError(t, Uninstall(ctx, u, "mirror_a"))
	require.Equal(t, 3, countCaptureTriggers(t, conn))
}
