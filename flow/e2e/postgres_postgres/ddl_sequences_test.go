//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Sequences that mirrored tables' defaults use are created on the destination, altered and owned
// like on the source.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Sequences() {
	m := s.newDDLMirror("sequences", scenarioSetup, "t1", "t2")
	for _, stmt := range []string{
		"CREATE SEQUENCE S.t1_n_seq START 100",
		"ALTER TABLE S.t1 ADD COLUMN n bigint DEFAULT nextval('S.t1_n_seq')",
		"ALTER SEQUENCE S.t1_n_seq INCREMENT BY 5 MAXVALUE 100000",
		"ALTER SEQUENCE S.t1_n_seq OWNED BY S.t1.n",
		"INSERT INTO S.t1 (id) VALUES (1000), (1001)",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "sequence t1_n_seq bigint increment=5")
	m.stop()
}
