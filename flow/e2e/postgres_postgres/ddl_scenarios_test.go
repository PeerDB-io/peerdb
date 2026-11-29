//go:build tilt

package postgres_postgres

import (
	"slices"
	"time"

	"github.com/stretchr/testify/require"
)

// Targeted DDL replication cases: each runs a few statements on the source, some from interleaved
// sessions, and requires the destination's schema and rows to converge without DDL errors.

// scenarioSetup has an enum and a domain that the tables use, and a domain that they do not.
var scenarioSetup = []string{
	"CREATE TYPE S.mood AS ENUM ('sad', 'ok', 'happy')",
	"CREATE DOMAIN S.posint AS integer CHECK (VALUE > 0)",
	"CREATE DOMAIN S.shorttext AS text CHECK (length(VALUE) < 200)",
	`CREATE TABLE S.t1 (id bigint PRIMARY KEY, a text, b integer DEFAULT 0, c numeric(10,2), m S.mood, d S.posint, ref bigint)`,
	`CREATE TABLE S.t2 (id bigint PRIMARY KEY, a text, b integer DEFAULT 0, c numeric(10,2), m S.mood, d S.posint, ref bigint)`,
	`INSERT INTO S.t1 SELECT g, 'a' || g, g, g * 1.5, (ARRAY['sad', 'ok', 'happy']::S.mood[])[1 + g % 3], g, NULL
		FROM generate_series(1, 20) g`,
	`INSERT INTO S.t2 SELECT g, 'a' || g, g, g * 1.5, (ARRAY['sad', 'ok', 'happy']::S.mood[])[1 + g % 3], g, NULL
		FROM generate_series(1, 20) g`,
}

// runScenario runs statements on a mirror of scenarioSetup, plus extraSetup, and requires the
// destination to converge.
func (s PeerFlowE2ETestSuitePG) runScenario(name string, extraSetup []string, stmts ...string) {
	m := s.newDDLMirror(name, append(slices.Clone(scenarioSetup), extraSetup...), "t1", "t2")
	for _, stmt := range stmts {
		m.exec(stmt)
	}
	m.converge(2 * time.Minute)
	m.stop()
}

// The first ALTER DOMAIN on a domain that existed before the mirror, but that no mirrored table
// used, must replicate: the baseline describes every user type, so the destination has its
// before state.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Domain_Unused_At_Start() {
	s.runScenario("dom_unused", nil,
		"ALTER DOMAIN S.shorttext ADD CONSTRAINT shorttext_max CHECK (length(VALUE) < 150)",
		"ALTER TABLE S.t1 ADD COLUMN st S.shorttext",
		"INSERT INTO S.t1 (id, st) VALUES (1000, 'x')",
	)
}

// Adding a column of a domain type with a constant default rewrites the table on the source
// (domain constraints must be checked), but the destination's ADD COLUMN reproduces the values,
// so nothing pages.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Domain_Column_Rewrite() {
	s.runScenario("dom_rewrite", nil,
		"ALTER TABLE S.t1 ADD COLUMN p S.posint DEFAULT 44",
		"INSERT INTO S.t1 (id) VALUES (1000)",
	)
}

// RENAME VALUE on an enum that existed before the mirror but no mirrored table used must
// replicate, and a table that starts using the enum later must not bring back the old label.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Enum_Unused_At_Start() {
	s.runScenario("enum_unused", []string{"CREATE TYPE S.color AS ENUM ('red', 'green')"},
		"ALTER TYPE S.color RENAME VALUE 'red' TO 'crimson'",
		"ALTER TABLE S.t1 ADD COLUMN col S.color",
		"INSERT INTO S.t1 (id, col) VALUES (1000, 'crimson')",
	)
}

// Renaming a table with a self-referencing foreign key changes the constraint's definition but
// not its OID: the destination must not drop and re-add it with a REFERENCES naming a table it
// does not have.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Self_FK_Table_Rename() {
	s.runScenario("self_fk", nil,
		"ALTER TABLE S.t2 ADD CONSTRAINT t2_ref_fk FOREIGN KEY (ref) REFERENCES S.t2(id) NOT VALID",
		"ALTER TABLE S.t2 RENAME TO t2_renamed; ALTER TABLE S.t2_renamed RENAME TO t2",
		"INSERT INTO S.t2 (id) VALUES (1000)",
	)
}

// A type change inside a released savepoint, followed by a multi-row INSERT, must deliver the
// first row with the new type: no row may share the DDL message's position in the stream.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Type_Change_In_Savepoint() {
	s.runScenario("savepoint", nil,
		"BEGIN; ALTER TABLE S.t1 ALTER COLUMN c TYPE numeric(14,6); INSERT INTO S.t1 (id, c) VALUES (1000, 1.234567); COMMIT",
		"BEGIN", "SAVEPOINT op", "ALTER TABLE S.t1 ALTER COLUMN c SET DATA TYPE numeric(16,7)", "RELEASE SAVEPOINT op",
		"SAVEPOINT op", "INSERT INTO S.t1 (id, c) SELECT g, 9826.9411777::numeric(16,7) FROM generate_series(1001, 1010) g",
		"RELEASE SAVEPOINT op", "COMMIT",
	)
}

// RENAME VALUE takes no lock on the tables that use the enum, so a transaction that wrote the
// old label before the rename can commit after it. Its row streams after the rename with the old
// label, and must be merged with the new one.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Enum_Rename_Concurrent_Row() {
	m := s.newDDLMirror("enum_row", scenarioSetup, "t1", "t2")
	m.run(
		ddlStep{session: 1, sql: "BEGIN"},
		ddlStep{session: 1, sql: "INSERT INTO S.t1 (id, m) VALUES (1000, 'sad')"},
		ddlStep{session: 0, sql: "ALTER TYPE S.mood RENAME VALUE 'sad' TO 'blue'"},
		ddlStep{session: 1, sql: "COMMIT"},
		ddlStep{session: 0, sql: "INSERT INTO S.t1 (id, m) VALUES (1001, 'blue')"},
	)
	m.converge(2 * time.Minute)
	m.stop()
}

// DDL on a table reads the enum it depends on without locking it, so it can read the enum before
// a concurrent RENAME VALUE and commit after it. Its message streams after the rename's with the
// old label, which the destination must not add back.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Enum_Rename_Concurrent_DDL() {
	m := s.newDDLMirror("enum_ddl", scenarioSetup, "t1", "t2")
	m.run(
		ddlStep{session: 1, sql: "BEGIN"},
		ddlStep{session: 1, sql: "ALTER TABLE S.t1 ADD COLUMN n int"},
		ddlStep{session: 0, sql: "ALTER TYPE S.mood RENAME VALUE 'happy' TO 'glad'"},
		ddlStep{session: 1, sql: "COMMIT"},
		ddlStep{session: 0, sql: "INSERT INTO S.t1 (id, m, n) VALUES (1000, 'glad', 7)"},
	)
	m.converge(2 * time.Minute)
	m.stop()
}

// CREATE INDEX and DROP INDEX are not ordered with other DDL on the table. A REPEATABLE READ
// transaction whose snapshot predates one of them describes the table without it and streams
// after it: the destination must not drop the new index or bring back the dropped one.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Unordered_Index() {
	m := s.newDDLMirror("unordered", append(slices.Clone(scenarioSetup), "CREATE INDEX t1_a_idx ON S.t1 (a)"), "t1", "t2")
	m.run(
		ddlStep{session: 1, sql: "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		ddlStep{session: 1, sql: "SELECT 1"},
		ddlStep{session: 0, sql: "CREATE INDEX t1_b_idx ON S.t1 (b)"},
		ddlStep{session: 1, sql: "ALTER TABLE S.t1 ADD COLUMN x1 int"},
		ddlStep{session: 1, sql: "COMMIT"},
		ddlStep{session: 1, sql: "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		ddlStep{session: 1, sql: "SELECT 1"},
		ddlStep{session: 0, sql: "DROP INDEX S.t1_a_idx"},
		ddlStep{session: 1, sql: "ALTER TABLE S.t1 ADD COLUMN x2 int"},
		ddlStep{session: 1, sql: "COMMIT"},
		ddlStep{session: 0, sql: "INSERT INTO S.t1 (id, a, b, x1, x2) VALUES (1000, 'x', 1, 1, 2)"},
	)
	dst := m.converge(2 * time.Minute)
	require.Contains(s.t, dst, "t1_b_idx")
	require.NotContains(s.t, dst, "t1_a_idx")
	m.stop()
}
