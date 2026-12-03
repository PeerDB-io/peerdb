//go:build tilt

package postgres_postgres

import (
	"context"
	"strings"
	"time"

	"github.com/stretchr/testify/require"
)

// Owners and grants on mirrored tables are replicated, including when other DDL on the table read
// it before a GRANT committed: GRANT takes no lock that orders it with that DDL.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_ACLs() {
	ctx := s.t.Context()
	role := "ddl_grantee_" + strings.ToLower(s.suffix)
	_, err := s.Conn().Exec(ctx, "CREATE ROLE "+role)
	require.NoError(s.t, err)
	s.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = s.Conn().Exec(ctx, "DROP OWNED BY "+role)
		_, _ = s.Conn().Exec(ctx, "DROP ROLE IF EXISTS "+role)
	})
	m := s.newDDLMirror("acls", scenarioSetup, "t1", "t2")
	m.run(
		ddlStep{session: 0, sql: "GRANT SELECT, UPDATE ON S.t1 TO " + role},
		ddlStep{session: 0, sql: "REVOKE UPDATE ON S.t1 FROM " + role},
		// REPEATABLE READ: a snapshot from before the GRANT
		ddlStep{session: 1, sql: "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		ddlStep{session: 1, sql: "SELECT 1"},
		ddlStep{session: 0, sql: "GRANT INSERT ON S.t1 TO " + role},
		ddlStep{session: 1, sql: "COMMENT ON TABLE S.t1 IS 'repeatable read'"},
		ddlStep{session: 1, sql: "COMMIT"},
		// READ COMMITTED: the table read before the GRANT committed
		ddlStep{session: 1, sql: "BEGIN"},
		ddlStep{session: 1, sql: "COMMENT ON TABLE S.t1 IS 'read committed'"},
		ddlStep{session: 0, sql: "GRANT DELETE ON S.t1 TO " + role},
		ddlStep{session: 1, sql: "COMMIT"},
		ddlStep{session: 0, sql: "ALTER TABLE S.t2 OWNER TO " + role},
		ddlStep{session: 0, sql: "INSERT INTO S.t1 (id) VALUES (1000)"},
	)
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, role+"=ard/")
	require.Contains(s.t, dst, "owner="+role)
	m.stop()
}
