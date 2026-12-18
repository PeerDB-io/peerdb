//go:build tilt

package ddl

import (
	"fmt"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func requireBlockingDDLError(t *testing.T, err error, contains string) {
	t.Helper()
	var ddlErr *exceptions.DDLReplicationError
	require.ErrorAs(t, err, &ddlErr)
	require.True(t, ddlErr.Blocking)
	require.ErrorContains(t, err, contains)
	require.ErrorContains(t, err, "have a role that can create event triggers")
	require.ErrorContains(t, err, "DDL capture script")
}

// an operator installs capture for a user that is not a superuser, and PeerDB uses it as that user
func TestCaptureInstallScript(t *testing.T) {
	ctx := t.Context()
	conn, open, newRole := testDatabase(t)
	role := newRole("ddlcap_user_")
	_, err := conn.Exec(ctx, `CREATE SCHEMA s; CREATE TABLE s.t (id int PRIMARY KEY, a text);
		CREATE PUBLICATION everything FOR ALL TABLES; GRANT USAGE ON SCHEMA s TO `+role)
	require.NoError(t, err)
	u := open(role, "ddlcap")

	// PeerDB never installs capture: until the script runs, checks fail and point to it
	installed, err := InstalledVersion(ctx, u)
	require.NoError(t, err)
	require.Zero(t, installed)
	requireBlockingDDLError(t, CheckCapture(ctx, u, []string{"s.t"}), "not installed")

	installCapture(t, conn, role)
	installed, err = InstalledVersion(ctx, u)
	require.NoError(t, err)
	require.Equal(t, int32(Version), installed)
	require.NoError(t, CheckCapture(ctx, u, []string{"s.t"}))
	require.NoError(t, TrackTables(ctx, u, []string{"s.t"}))

	// partitions and inheritance children replicate with their parent, which is what is mirrored
	_, err = conn.Exec(ctx, `CREATE TABLE s."Parent" (id int) PARTITION BY LIST (id);
		CREATE TABLE s."Part" PARTITION OF s."Parent" FOR VALUES IN (1); CREATE TABLE s."Kid" () INHERITS (s.t)`)
	require.NoError(t, err)
	require.NoError(t, CheckCapture(ctx, u, []string{"s.t", "s.Parent"}))
	err = CheckCapture(ctx, u, []string{"s.t", "s.Part", "s.Parent", "s.Kid"})
	require.EqualError(t, err, `"s"."Kid", "s"."Part": with replicate_ddl, partitions and inheritance children`+
		` replicate with their parent; mirror the parent instead`)

	// nothing capture stores is published, even by FOR ALL TABLES
	var published int
	require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM pg_publication_tables WHERE schemaname = '_peerdb_ddl'`).
		Scan(&published))
	require.Zero(t, published)

	// a user the script was not run for may not use capture, and is told to run it
	other := newRole("ddlcap_user_")
	otherConn := open(other, "ddlcap")
	err = CheckCapture(ctx, otherConn, []string{"s.t"})
	requireBlockingDDLError(t, err, "may not use DDL capture")
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, pgerrcode.InsufficientPrivilege, pgErr.Code)

	// any version other than this PeerDB's fails the check until the script runs again
	_, err = conn.Exec(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION _peerdb_ddl.capture_version() RETURNS int
		LANGUAGE sql IMMUTABLE AS 'SELECT %d'`, Version+1))
	require.NoError(t, err)
	requireBlockingDDLError(t, CheckCapture(ctx, u, []string{"s.t"}),
		fmt.Sprintf("version %d, and this PeerDB version needs %d", Version+1, Version))
	installCapture(t, conn, role)
	require.NoError(t, CheckCapture(ctx, u, []string{"s.t"}))
}

// Partitions and inheritance children a DDL message attaches, detaches, creates or drops are
// remapped to, or no longer remapped to, their mirrored parent from the message on.
func TestFollowHierarchy(t *testing.T) {
	// 10 is a mirrored partitioned table with partitions 11 and 12; 20 a mirrored table with an
	// inheritance child 21; 30 a table that is not mirrored, with a partition 31
	mirrored := map[uint32]string{10: "App.Parent", 20: "App.Base"}
	childToParent := map[uint32]uint32{11: 10, 12: 10}
	inheritance := false
	follow := func(tables string) map[uint32]byte {
		t.Helper()
		payload := fmt.Appendf(nil, `{"v": %d, "tag": "ALTER TABLE", "tables": %s}`, Version, tables)
		decoded, err := Decode(t.Context(), nil, payload, nil)
		require.NoError(t, err)
		var relkinds map[uint32]byte
		childToParent, relkinds = decoded.FollowHierarchy(childToParent, mirrored, inheritance)
		return relkinds
	}

	// DETACH 11, ATTACH 13: the parent's children list
	require.Equal(t, map[uint32]byte{10: 'p'},
		follow(`[{"oid": "10", "post": {"relkind": "p", "children": [{"oid": "12"}, {"oid": "13"}]}}]`))
	require.Equal(t, map[uint32]uint32{12: 10, 13: 10}, childToParent)
	// CREATE TABLE ... PARTITION OF: the child's parents
	require.Equal(t, map[uint32]byte{10: 'p'}, follow(`[{"oid": "14", "post": {"relkind": "r",
		"partition_bound": "FOR VALUES IN (4)", "parents": [{"oid": "10", "schema": "App", "name": "Parent"}]}}]`))
	require.Equal(t, map[uint32]uint32{12: 10, 13: 10, 14: 10}, childToParent)
	// DROP TABLE of a partition
	require.Empty(t, follow(`[{"oid": "12", "post": null}]`))
	require.Equal(t, map[uint32]uint32{13: 10, 14: 10}, childToParent)
	// a partition of a table that is not mirrored stays as it is
	require.Empty(t, follow(`[{"oid": "31", "post": {"relkind": "r", "partition_bound": "DEFAULT", "parents": [{"oid": "30"}]}},
		{"oid": "30", "post": {"relkind": "p", "children": [{"oid": "31"}]}}]`))
	require.Equal(t, map[uint32]uint32{13: 10, 14: 10}, childToParent)

	// inheritance children are remapped only when the mirror handles inheritance
	inherit := `[{"oid": "21", "post": {"relkind": "r", "parents": [{"oid": "20", "schema": "App", "name": "Base"}]}}]`
	require.Empty(t, follow(inherit))
	require.NotContains(t, childToParent, uint32(21))
	inheritance = true
	require.Equal(t, map[uint32]byte{20: 'r'}, follow(inherit))
	require.Equal(t, uint32(20), childToParent[21])
	// NO INHERIT
	require.Empty(t, follow(`[{"oid": "21", "post": {"relkind": "r", "parents": null}}]`))
	require.Equal(t, map[uint32]uint32{13: 10, 14: 10}, childToParent)

	// the map passed in is left as it was
	before := map[uint32]uint32{13: 10}
	payload := fmt.Appendf(nil, `{"v": %d, "tag": "DROP TABLE", "tables": [{"oid": "13", "post": null}]}`, Version)
	decoded, err := Decode(t.Context(), nil, payload, nil)
	require.NoError(t, err)
	after, _ := decoded.FollowHierarchy(before, mirrored, inheritance)
	require.Empty(t, after)
	require.Equal(t, map[uint32]uint32{13: 10}, before)
	after, _ = decoded.FollowHierarchy(nil, mirrored, inheritance)
	require.Equal(t, map[uint32]uint32{}, after, "a map the caller can add to")
}
