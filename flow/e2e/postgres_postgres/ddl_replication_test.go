//go:build tilt

package postgres_postgres

import (
	"time"

	"github.com/stretchr/testify/require"
)

// Test_DDL_Replication runs a migration-like mix of table DDL and DML on the source of a mirror
// that replicates DDL, and requires the destination's schema and data to converge to the source's.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication() {
	m := s.newDDLMirror("migration", []string{
		"CREATE TABLE S.t1 (id bigint PRIMARY KEY, a text, b int DEFAULT 0, c numeric(10,2))",
		"CREATE TABLE S.t2 (id bigint PRIMARY KEY, t1_id bigint, note text)",
		"INSERT INTO S.t1 SELECT g, 'a' || g, g, g * 1.5 FROM generate_series(1, 20) g",
		"INSERT INTO S.t2 SELECT g, g, 'n' || g FROM generate_series(1, 20) g",
	}, "t1", "t2")

	// each step runs as one simple-protocol query string, like a migration tool would send it
	steps := []string{
		// columns, with rows written after each change
		`ALTER TABLE S.t1 ADD COLUMN d text DEFAULT 'x'; INSERT INTO S.t1 (id, a, d) VALUES (100, 'after-add', 'dval')`,
		`ALTER TABLE S.t1 RENAME COLUMN a TO a_renamed`,
		`UPDATE S.t1 SET a_renamed = 'renamed!' WHERE id = 1`,
		`ALTER TABLE S.t1 ALTER COLUMN b TYPE bigint`,
		`INSERT INTO S.t1 (id, a_renamed, b, c) VALUES (101, 'big', 3000000000, 1)`,
		`ALTER TABLE S.t1 ALTER COLUMN d SET DEFAULT 'y', ALTER COLUMN a_renamed SET NOT NULL`,
		`ALTER TABLE S.t2 ADD COLUMN e int, ADD COLUMN f int GENERATED ALWAYS AS (e * 2) STORED,
			ALTER COLUMN note TYPE varchar(200)`,
		`UPDATE S.t2 SET e = id`,
		`ALTER TABLE S.t1 DROP COLUMN c`,
		`INSERT INTO S.t1 (id, a_renamed, b) VALUES (102, 'after-drop', 5)`,
		// DDL and rows in one transaction: the row must be merged after the column exists
		`BEGIN; ALTER TABLE S.t2 ADD COLUMN g text; INSERT INTO S.t2 (id, g) VALUES (200, 'same-txn');
			UPDATE S.t2 SET g = 'g' || id WHERE id < 5; COMMIT`,
		// ADD, UPDATE, RENAME in one query string
		`ALTER TABLE S.t1 ADD COLUMN ms int; UPDATE S.t1 SET ms = 1 WHERE id = 1;
			ALTER TABLE S.t1 RENAME COLUMN ms TO ms_renamed`,
		// savepoint rollback: only kept and kept2 reach the destination
		`BEGIN; ALTER TABLE S.t1 ADD COLUMN kept int; SAVEPOINT s; ALTER TABLE S.t1 ADD COLUMN rolled_back int;
			ROLLBACK TO SAVEPOINT s; ALTER TABLE S.t1 ADD COLUMN kept2 int; UPDATE S.t1 SET kept = 7, kept2 = 8; COMMIT`,
		// indexes and constraints
		`CREATE INDEX t1_b_idx ON S.t1 (b)`,
		`CREATE UNIQUE INDEX t1_lower_a_idx ON S.t1 (lower(a_renamed)) INCLUDE (b) WHERE b > 0`,
		`ALTER INDEX S.t1_b_idx RENAME TO t1_b_idx2`,
		`CREATE INDEX CONCURRENTLY t2_note_idx ON S.t2 (note)`,
		`ALTER TABLE S.t1 ADD CONSTRAINT t1_b_pos CHECK (b >= 0)`,
		`ALTER TABLE S.t2 ADD CONSTRAINT t2_t1_fk FOREIGN KEY (t1_id) REFERENCES S.t1(id) NOT VALID`,
		`ALTER TABLE S.t2 VALIDATE CONSTRAINT t2_t1_fk`,
		`ALTER TABLE S.t1 RENAME CONSTRAINT t1_b_pos TO t1_b_nonneg`,
		`DROP INDEX S.t1_b_idx2`,
		// types
		`CREATE TYPE S.mood AS ENUM ('sad', 'ok'); ALTER TABLE S.t1 ADD COLUMN mood S.mood`,
		`ALTER TYPE S.mood ADD VALUE 'happy' AFTER 'ok'`,
		`INSERT INTO S.t1 (id, a_renamed, b, mood) VALUES (103, 'enum', 1, 'happy')`,
		`ALTER TYPE S.mood RENAME VALUE 'sad' TO 'blue'`,
		`CREATE DOMAIN S.posint AS int CHECK (VALUE > 0); ALTER TABLE S.t2 ADD COLUMN q S.posint`,
		`UPDATE S.t2 SET q = id`,
		// DDL from a DO block
		`DO $$ BEGIN EXECUTE 'ALTER TABLE S.t1 ADD COLUMN from_do int'; END $$`,
		`INSERT INTO S.t1 (id, a_renamed, b, from_do) VALUES (104, 'do', 1, 4)`,
		`ALTER TABLE S.t1 DROP COLUMN ms_renamed`,
		// primary key change
		`ALTER TABLE S.t2 ADD COLUMN k int NOT NULL DEFAULT 0`,
		`ALTER TABLE S.t2 DROP CONSTRAINT t2_pkey, ADD PRIMARY KEY (id, k)`,
		`INSERT INTO S.t2 (id, k, note) VALUES (1, 1, 'same id, new key')`,
		`DELETE FROM S.t1 WHERE id = 100`,
	}
	for _, step := range steps {
		m.exec(step)
	}
	dst := m.converge(4 * time.Minute)

	// the comparison must not pass vacuously (format() prints booleans as t and f)
	for _, want := range []string{
		"column t1.a_renamed text notnull=t",
		"column t1.b bigint",
		"column t2.f integer notnull=f default=(e * 2) identity= generated=s",
		"constraint t1.t1_b_nonneg CHECK ((b >= 0)) validated=t",
		"constraint t2.t2_pkey PRIMARY KEY (id, k)",
		"constraint t2.t2_t1_fk FOREIGN KEY (t1_id) REFERENCES " + m.schema + ".t1(id) validated=t",
		"enum mood blue,ok,happy",
		"domain posint integer notnull=f CHECK ((VALUE > 0))",
	} {
		require.Contains(s.t, dst, want)
	}
	for _, gone := range []string{"rolled_back", "ms_renamed", "t1_b_idx2"} {
		require.NotContains(s.t, dst, gone)
	}

	m.stop()
}
