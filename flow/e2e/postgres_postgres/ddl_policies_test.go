//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Row-level security and policies on mirrored tables are replicated.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Policies() {
	m := s.newDDLMirror("policies", scenarioSetup, "t1", "t2")
	for _, stmt := range []string{
		"ALTER TABLE S.t1 ENABLE ROW LEVEL SECURITY",
		"CREATE POLICY readers ON S.t1 FOR SELECT USING (b > 0)",
		"CREATE POLICY writers ON S.t1 AS RESTRICTIVE FOR INSERT WITH CHECK (a IS NOT NULL)",
		"ALTER POLICY readers ON S.t1 RENAME TO all_readers",
		"ALTER POLICY all_readers ON S.t1 USING (b > 1)",
		"CREATE POLICY gone ON S.t2 USING (true)",
		"DROP POLICY gone ON S.t2",
		"INSERT INTO S.t1 (id, a) VALUES (1000, 'x')",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "policy t1.all_readers SELECT (b > 1)")
	require.Contains(s.t, dst, "table t1 rls=t")
	require.NotContains(s.t, dst, "policy t2.gone")
	m.stop()
}
