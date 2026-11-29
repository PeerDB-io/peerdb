//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Views over mirrored tables are created, renamed, redefined and dropped, including when a dropped
// column takes a view with it.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Views() {
	m := s.newDDLMirror("views", scenarioSetup, "t1", "t2")
	for _, stmt := range []string{
		"CREATE VIEW S.v1 AS SELECT id, a FROM S.t1 WHERE b > 0",
		"ALTER VIEW S.v1 RENAME TO v1_renamed",
		"CREATE OR REPLACE VIEW S.v1_renamed AS SELECT id, a, b FROM S.t1 WHERE b > 0",
		"CREATE VIEW S.v2 AS SELECT t1.id, t2.c FROM S.t1 JOIN S.t2 ON t2.id = t1.id",
		"ALTER TABLE S.t2 ADD COLUMN gone int; CREATE VIEW S.v3 AS SELECT id, gone FROM S.t2",
		"ALTER TABLE S.t2 DROP COLUMN gone CASCADE",
		"CREATE MATERIALIZED VIEW S.mv AS SELECT count(*) AS n FROM S.t1",
		"INSERT INTO S.t1 (id, b) VALUES (1000, 1)",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "view v1_renamed")
	require.Contains(s.t, dst, "view v2")
	require.NotContains(s.t, dst, "view v3")
	m.stop()
}
