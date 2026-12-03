//go:build tilt

package postgres_postgres

import (
	"slices"
	"time"

	"github.com/stretchr/testify/require"
)

// Triggers on mirrored tables are created, renamed, enabled and disabled, recreated when their
// definition changes, and dropped.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Triggers() {
	m := s.newDDLMirror("triggers", append(slices.Clone(scenarioSetup),
		"CREATE FUNCTION S.fill_a() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.a := coalesce(NEW.a, 'trg'); RETURN NEW; END $$"),
		"t1", "t2")
	for _, stmt := range []string{
		"CREATE TRIGGER t1_fill BEFORE INSERT ON S.t1 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"CREATE TRIGGER t2_fill BEFORE INSERT ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"ALTER TRIGGER t1_fill ON S.t1 RENAME TO t1_fill_renamed",
		"ALTER TABLE S.t1 DISABLE TRIGGER t1_fill_renamed",
		"ALTER TABLE S.t2 ENABLE ALWAYS TRIGGER t2_fill",
		"CREATE OR REPLACE TRIGGER t2_fill BEFORE INSERT OR UPDATE ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"CREATE TRIGGER t2_gone AFTER DELETE ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"DROP TRIGGER t2_gone ON S.t2",
		"INSERT INTO S.t1 (id) VALUES (1000)",
	} {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "t1_fill_renamed")
	require.Contains(s.t, dst, "BEFORE INSERT OR UPDATE ON "+m.schema+".t2")
	require.NotContains(s.t, dst, "t2_gone")
	m.stop()
}
