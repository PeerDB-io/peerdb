//go:build tilt

package postgres_postgres

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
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

// runScenario runs statements on a mirror of scenarioSetup, plus extraSetup, requires the
// destination to converge, and returns the destination's description.
func (s PeerFlowE2ETestSuitePG) runScenario(name string, extraSetup []string, stmts ...string) string {
	m := s.newDDLMirror(name, append(slices.Clone(scenarioSetup), extraSetup...), "t1", "t2")
	for _, stmt := range stmts {
		m.exec(stmt)
	}
	dst := m.converge(2 * time.Minute)
	m.stop()
	return dst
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

// Partitions created, detached and dropped on the source follow on the destination, at any
// depth, with the rows routed to them. A table attached to the parent pages, because rows it had
// before were never replicated; this one has none, so the destination still converges.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Partitions() {
	m := s.newDDLMirror("partitions", []string{
		`CREATE TABLE S."Events" (id bigint NOT NULL, "Kind" text, PRIMARY KEY (id)) PARTITION BY RANGE (id)`,
		`CREATE TABLE S."Events_1" PARTITION OF S."Events" FOR VALUES FROM (0) TO (100)`,
		`CREATE TABLE S."Events_2" PARTITION OF S."Events" FOR VALUES FROM (100) TO (200)`,
		`CREATE TABLE S."Events_3" PARTITION OF S."Events" FOR VALUES FROM (200) TO (300)`,
		`INSERT INTO S."Events" SELECT g, 'k' || g FROM generate_series(1, 250) g`,
	}, "Events")
	for _, stmt := range []string{
		`CREATE TABLE S."Events_4" PARTITION OF S."Events" FOR VALUES FROM (300) TO (400) PARTITION BY RANGE (id)`,
		`CREATE TABLE S."Events_4a" PARTITION OF S."Events_4" FOR VALUES FROM (300) TO (350)`,
		`INSERT INTO S."Events" SELECT g, 'new' FROM generate_series(300, 340) g`,
		`CREATE INDEX "Events_4a_Kind" ON S."Events_4a" ("Kind")`,
		`ALTER TABLE S."Events_3" ADD CONSTRAINT "Events_3_Kind" CHECK ("Kind" <> '')`,
		`UPDATE S."Events" SET "Kind" = 'updated' WHERE id IN (5, 205, 305)`,
		`DELETE FROM S."Events" WHERE id IN (6, 206, 306)`,
		`ALTER TABLE S."Events" DETACH PARTITION S."Events_1"`,
		`INSERT INTO S."Events_1" VALUES (0, 'detached')`,
		`DROP TABLE S."Events_2"`,
		`ALTER TABLE S."Events" ADD COLUMN "Note" text`,
		`INSERT INTO S."Events" VALUES (260, 'after', 'n'), (345, 'after', 'n')`,
	} {
		m.exec(stmt)
	}
	dst := m.converge(3 * time.Minute)
	require.Contains(s.t, dst, "inherits Events_4a Events_4 FOR VALUES FROM ('300') TO ('350')")
	require.Contains(s.t, dst, "Events_4a_Kind")
	require.NotContains(s.t, dst, "inherits Events_1 ")
	require.NotContains(s.t, dst, "Events_2")

	m.exec(`CREATE TABLE S."Loose" (id bigint NOT NULL, "Kind" text, "Note" text)`)
	m.exec(`ALTER TABLE S."Events" ATTACH PARTITION S."Loose" FOR VALUES FROM (400) TO (500)`)
	m.exec(`INSERT INTO S."Events" VALUES (450, 'attached', 'n')`)
	e2e.EnvWaitFor(s.t, m.env, 2*time.Minute, "attached partition", func() bool {
		_, _, ok := m.compare(s.t.Context())
		return ok
	})
	alerts := m.ddlErrors(s.t.Context())
	require.Len(s.t, alerts, 1)
	require.Contains(s.t, alerts[0], `"Loose" joined`)
	m.stop()
}

// A mirror that replicates DDL back to the source of another one would send every statement
// around in a loop, so validation rejects it.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Rejects_Reverse_Mirror() {
	m := s.newDDLMirror("reverse", scenarioSetup, "t1")
	reverse := proto.CloneOf(m.config)
	reverse.FlowJobName = m.config.FlowJobName + "_back"
	reverse.SourceName, reverse.DestinationName = m.config.DestinationName, m.config.SourceName
	client, err := e2e.NewApiClient()
	require.NoError(s.t, err)
	_, err = client.ValidateCDCMirror(s.t.Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: reverse})
	st, ok := status.FromError(err)
	require.True(s.t, ok, "expected a gRPC status error, got %v", err)
	require.Equal(s.t, codes.FailedPrecondition, st.Code())
	require.Equal(s.t, "mirror "+m.config.FlowJobName+" already replicates DDL from "+m.config.SourceName+" to "+
		m.config.DestinationName+"; DDL can only be replicated in one direction between two peers", st.Message())
	m.stop()
}

// Triggers on mirrored tables are created, renamed, enabled and disabled, recreated when their
// definition changes, and dropped.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Triggers() {
	dst := s.runScenario("triggers",
		[]string{"CREATE FUNCTION S.fill_a() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.a := coalesce(NEW.a, 'trg'); RETURN NEW; END $$"},
		"CREATE TRIGGER t1_fill BEFORE INSERT ON S.t1 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"CREATE TRIGGER t2_fill BEFORE INSERT ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"ALTER TRIGGER t1_fill ON S.t1 RENAME TO t1_fill_renamed",
		"ALTER TABLE S.t1 DISABLE TRIGGER t1_fill_renamed",
		"ALTER TABLE S.t2 ENABLE ALWAYS TRIGGER t2_fill",
		"CREATE OR REPLACE TRIGGER t2_fill BEFORE INSERT OR UPDATE ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"CREATE TRIGGER t2_gone AFTER DELETE ON S.t2 FOR EACH ROW EXECUTE FUNCTION S.fill_a()",
		"DROP TRIGGER t2_gone ON S.t2",
		"INSERT INTO S.t1 (id) VALUES (1000)",
	)
	require.Contains(s.t, dst, "t1_fill_renamed")
	require.Contains(s.t, dst, "t2_fill BEFORE INSERT OR UPDATE ON ")
	require.NotContains(s.t, dst, "t2_gone")
}

// Row-level security and policies on mirrored tables are replicated.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Policies() {
	dst := s.runScenario("policies", nil,
		"ALTER TABLE S.t1 ENABLE ROW LEVEL SECURITY",
		"CREATE POLICY readers ON S.t1 FOR SELECT USING (b > 0)",
		"CREATE POLICY writers ON S.t1 AS RESTRICTIVE FOR INSERT WITH CHECK (a IS NOT NULL)",
		"ALTER POLICY readers ON S.t1 RENAME TO all_readers",
		"ALTER POLICY all_readers ON S.t1 USING (b > 1)",
		"CREATE POLICY gone ON S.t2 USING (true)",
		"DROP POLICY gone ON S.t2",
		"INSERT INTO S.t1 (id, a) VALUES (1000, 'x')",
	)
	require.Contains(s.t, dst, "policy t1.all_readers SELECT (b > 1)")
	require.Contains(s.t, dst, "table t1 rls=t")
	require.NotContains(s.t, dst, "policy t2.gone")
}

// Comments on tables, columns, constraints and indexes, storage parameters and replica identity
// are replicated.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Comments_And_Settings() {
	dst := s.runScenario("settings", nil,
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
	)
	require.Contains(s.t, dst, "comment=mirrored table one")
	require.Contains(s.t, dst, "the b column")
}

// Owners and grants on mirrored tables are replicated, including when other DDL on the table read
// it before a GRANT committed: GRANT takes no lock that orders it with that DDL.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_ACLs() {
	ctx := s.t.Context()
	role := "ddl_grantee_" + strings.ToLower(s.suffix)
	_, err := s.Conn().Exec(ctx, "CREATE ROLE "+role)
	require.NoError(s.t, err)
	m := s.newDDLMirror("acls", scenarioSetup, "t1", "t2")
	// Runs before the mirror's databases are dropped, which can fail while the slot is still active:
	// the role's grants and ownership go with DROP OWNED in each database, so DROP ROLE doesn't depend on it.
	s.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, conn := range []*pgx.Conn{m.src, m.dst} {
			_, err := conn.Exec(ctx, "DROP OWNED BY "+role)
			require.NoError(s.t, err)
		}
		_, err := s.Conn().Exec(ctx, "DROP ROLE "+role)
		require.NoError(s.t, err)
	})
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

// Views over mirrored tables are created, renamed, redefined and dropped, including when a dropped
// column takes a view with it.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Views() {
	dst := s.runScenario("views", nil,
		"CREATE VIEW S.v1 AS SELECT id, a FROM S.t1 WHERE b > 0",
		"ALTER VIEW S.v1 RENAME TO v1_renamed",
		"CREATE OR REPLACE VIEW S.v1_renamed AS SELECT id, a, b FROM S.t1 WHERE b > 0",
		"CREATE VIEW S.v2 AS SELECT t1.id, t2.c FROM S.t1 JOIN S.t2 ON t2.id = t1.id",
		"ALTER TABLE S.t2 ADD COLUMN gone int; CREATE VIEW S.v3 AS SELECT id, gone FROM S.t2",
		"ALTER TABLE S.t2 DROP COLUMN gone CASCADE",
		"CREATE MATERIALIZED VIEW S.mv AS SELECT count(*) AS n FROM S.t1",
		"INSERT INTO S.t1 (id, b) VALUES (1000, 1)",
	)
	require.Contains(s.t, dst, "view v1_renamed")
	require.Contains(s.t, dst, "view v2")
	require.NotContains(s.t, dst, "view v3")
}

// Functions that mirrored tables come to depend on are created on the destination, redefined where
// they exist, and dropped.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Functions() {
	dst := s.runScenario("functions", nil,
		"CREATE FUNCTION S.twice(x int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x * 2'",
		"ALTER TABLE S.t1 ADD COLUMN tw int GENERATED ALWAYS AS (S.twice(b)) STORED",
		"CREATE FUNCTION S.positive(x int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x > 0'",
		"ALTER TABLE S.t2 ADD CONSTRAINT b_positive CHECK (S.positive(b))",
		"CREATE OR REPLACE FUNCTION S.positive(x int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x >= 0'",
		"CREATE FUNCTION S.unused() RETURNS int LANGUAGE sql AS 'SELECT 1'",
		"DROP FUNCTION S.unused()",
		"INSERT INTO S.t1 (id, b) VALUES (1000, 21)",
	)
	require.Contains(s.t, dst, "SELECT x >= 0")
}

// Sequences that mirrored tables' defaults use are created on the destination, altered and owned
// like on the source.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication_Sequences() {
	dst := s.runScenario("sequences", nil,
		"CREATE SEQUENCE S.t1_n_seq START 100",
		// added with the default, nextval would rewrite t1 with values the destination can't reproduce, which pages
		"ALTER TABLE S.t1 ADD COLUMN n bigint",
		"ALTER TABLE S.t1 ALTER COLUMN n SET DEFAULT nextval('S.t1_n_seq')",
		"ALTER SEQUENCE S.t1_n_seq INCREMENT BY 5 MAXVALUE 100000",
		"ALTER SEQUENCE S.t1_n_seq OWNED BY S.t1.n",
		"INSERT INTO S.t1 (id) VALUES (1000), (1001)",
	)
	require.Contains(s.t, dst, "sequence t1_n_seq bigint increment=5")
}
