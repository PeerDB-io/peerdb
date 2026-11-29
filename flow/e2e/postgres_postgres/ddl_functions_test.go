//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Functions that mirrored tables come to depend on are created on the destination, redefined where
// they exist, and dropped.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Functions() {
	m := s.newDDLMirror("functions", scenarioSetup, "t1", "t2")
	for _, stmt := range []string{
		"CREATE FUNCTION S.twice(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x * 2'",
		"ALTER TABLE S.t1 ADD COLUMN tw int GENERATED ALWAYS AS (S.twice(b)) STORED",
		"CREATE FUNCTION S.positive(x int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x > 0'",
		"ALTER TABLE S.t2 ADD CONSTRAINT b_positive CHECK (S.positive(b))",
		"CREATE OR REPLACE FUNCTION S.positive(x int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x >= 0'",
		"CREATE FUNCTION S.unused() RETURNS int LANGUAGE sql AS 'SELECT 1'",
		"DROP FUNCTION S.unused()",
		"INSERT INTO S.t1 (id, b) VALUES (1000, 21)",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "SELECT x >= 0")
	m.stop()
}
