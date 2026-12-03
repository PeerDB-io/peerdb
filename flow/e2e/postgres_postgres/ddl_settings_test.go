//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Comments on tables, columns, constraints and indexes, storage parameters and replica identity
// are replicated.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Comments_And_Settings() {
	m := s.newDDLMirror("settings", scenarioSetup, "t1", "t2")
	for _, stmt := range []string{
		"COMMENT ON TABLE S.t1 IS 'mirrored table one'",
		"COMMENT ON COLUMN S.t1.b IS 'the b column'",
		"ALTER TABLE S.t1 ADD COLUMN n int; COMMENT ON COLUMN S.t1.n IS 'new'",
		"ALTER TABLE S.t1 ADD CONSTRAINT b_nonneg CHECK (b >= 0); COMMENT ON CONSTRAINT b_nonneg ON S.t1 IS 'checked'",
		"CREATE UNIQUE INDEX t2_a_idx ON S.t2 (a); COMMENT ON INDEX S.t2_a_idx IS 'unique a'",
		"ALTER TABLE S.t1 SET (fillfactor = 80, autovacuum_enabled = false)",
		"ALTER TABLE S.t1 RESET (autovacuum_enabled)",
		"ALTER TABLE S.t1 REPLICA IDENTITY FULL",
		"ALTER TABLE S.t2 ALTER COLUMN a SET NOT NULL; ALTER TABLE S.t2 REPLICA IDENTITY USING INDEX t2_a_idx",
		"INSERT INTO S.t1 (id, n) VALUES (1000, 1)",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "comment=mirrored table one")
	require.Contains(s.t, dst, "the b column")
	m.stop()
}
