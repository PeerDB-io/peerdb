//go:build tilt

package postgres_postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

// describeSchemaSQL lists, one line per item, everything replicated DDL must reproduce in a
// schema: columns, constraints, indexes, triggers, policies, RLS, comments, enum labels, domains
// and views. Lines are sorted, so source and destination compare as strings.
const describeSchemaSQL = `SELECT COALESCE(string_agg(line, E'\n' ORDER BY line), '') FROM (
  SELECT format('column %s.%s %s notnull=%s default=%s identity=%s generated=%s %s', c.relname, a.attname,
         format_type(a.atttypid, a.atttypmod), a.attnotnull, pg_get_expr(d.adbin, d.adrelid), a.attidentity,
         a.attgenerated, col_description(c.oid, a.attnum)) AS line
  FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
  UNION ALL
  SELECT format('constraint %s.%s %s validated=%s', c.relname, co.conname, pg_get_constraintdef(co.oid), co.convalidated)
  FROM pg_constraint co JOIN pg_class c ON c.oid = co.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND co.contype <> 'n'
  UNION ALL
  SELECT format('index %s', pg_get_indexdef(i.indexrelid))
  FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1
  UNION ALL
  SELECT format('trigger %s enabled=%s', pg_get_triggerdef(t.oid), t.tgenabled)
  FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND NOT t.tgisinternal
  UNION ALL
  SELECT format('policy %s.%s %s %s %s', p.tablename, p.policyname, p.cmd, p.qual, p.with_check)
  FROM pg_policies p WHERE p.schemaname = $1
  UNION ALL
  SELECT format('table %s rls=%s comment=%s', c.relname, c.relrowsecurity, obj_description(c.oid, 'pg_class'))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
  UNION ALL
  SELECT format('enum %s %s', t.typname, (SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
                                           FROM pg_enum e WHERE e.enumtypid = t.oid))
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typtype = 'e'
  UNION ALL
  SELECT format('domain %s %s notnull=%s %s', t.typname, format_type(t.typbasetype, t.typtypmod), t.typnotnull,
                (SELECT string_agg(pg_get_constraintdef(co.oid), ',' ORDER BY co.conname)
                 FROM pg_constraint co WHERE co.contypid = t.oid))
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typtype = 'd'
  UNION ALL
  SELECT format('view %s %s', c.relname, pg_get_viewdef(c.oid))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind = 'v'
) s`

func describeSchema(ctx context.Context, conn *pgx.Conn, schema string) (string, error) {
	var description string
	err := conn.QueryRow(ctx, describeSchemaSQL, schema).Scan(&description)
	return description, err
}

// tableRows returns a table's rows as JSON objects ordered by id, so column order does not matter.
func tableRows(ctx context.Context, conn *pgx.Conn, table string) ([]map[string]any, error) {
	var rows []byte
	if err := conn.QueryRow(ctx,
		fmt.Sprintf("SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY t.id), '[]') FROM %s t", table)).Scan(&rows); err != nil {
		return nil, err
	}
	var result []map[string]any
	err := json.Unmarshal(rows, &result)
	return result, err
}

// Test_DDL_Replication runs a migration-like mix of DDL and DML on the source of a mirror that
// replicates DDL, and requires the destination's schema and data to converge to the source's.
func (s PeerFlowE2ETestSuitePG) Test_DDL_Replication() {
	ctx := s.t.Context()
	srcConn, srcPeerName, schema := setupDedicatedPgDumpSource(s.t, s.suffix+"_ddl")

	dstDBName := "e2e_ddl_dst_" + s.suffix
	_, err := s.Conn().Exec(ctx, "CREATE DATABASE "+dstDBName)
	require.NoError(s.t, err)
	cfg := internal.GetAncillaryPostgresConfigFromEnv()
	s.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=postgres",
			cfg.Host, cfg.Port, cfg.User, cfg.Password))
		if err != nil {
			return
		}
		defer conn.Close(ctx)
		_, _ = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+dstDBName+" WITH (FORCE)")
	})
	dstConn, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s",
		cfg.Host, cfg.Port, cfg.User, cfg.Password, dstDBName))
	require.NoError(s.t, err)
	s.t.Cleanup(func() { dstConn.Close(context.Background()) })
	dstPeerCfg := internal.GetAncillaryPostgresConfigFromEnv()
	dstPeerCfg.Database = dstDBName
	dstPeerName := "ddl_dst_" + s.suffix
	e2e.CreatePeer(s.t, &protos.Peer{
		Name: dstPeerName, Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{PostgresConfig: dstPeerCfg},
	})

	q := func(sql string) string { return strings.ReplaceAll(sql, "S.", schema+".") }
	exec := func(sql string) {
		s.t.Helper()
		_, err := srcConn.Exec(ctx, q(sql))
		require.NoError(s.t, err, q(sql))
	}

	exec(`CREATE TABLE S.t1 (id bigint PRIMARY KEY, a text, b int DEFAULT 0, c numeric(10,2));
		CREATE TABLE S.t2 (id bigint PRIMARY KEY, t1_id bigint, note text);
		INSERT INTO S.t1 SELECT g, 'a' || g, g, g * 1.5 FROM generate_series(1, 20) g;
		INSERT INTO S.t2 SELECT g, g, 'n' || g FROM generate_series(1, 20) g`)

	flowConfig := &protos.FlowConnectionConfigs{
		FlowJobName:     s.attachSuffix("test_ddl_repl"),
		SourceName:      srcPeerName,
		DestinationName: dstPeerName,
		TableMappings: []*protos.TableMapping{
			{SourceTableIdentifier: schema + ".t1", DestinationTableIdentifier: schema + ".t1"},
			{SourceTableIdentifier: schema + ".t2", DestinationTableIdentifier: schema + ".t2"},
		},
		MaxBatchSize:       100,
		IdleTimeoutSeconds: 2,
		DoInitialSnapshot:  true,
		System:             protos.TypeSystem_PG,
		Env:                map[string]string{"PEERDB_PG_AUTOMATED_SCHEMA_DUMP": "true", "PEERDB_PG_DDL_REPLICATION": "true"},
		SourceConnectorConfig: &protos.FlowConnectionConfigs_PostgresCdcConfig{
			PostgresCdcConfig: &protos.PostgresCdcConfig{ReplicateDdl: true},
		},
	}
	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, flowConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, env, flowConfig)
	e2e.EnvWaitFor(s.t, env, 3*time.Minute, "initial load", func() bool {
		var n int64
		return dstConn.QueryRow(ctx, q("SELECT count(*) FROM S.t2")).Scan(&n) == nil && n == 20
	})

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
		// triggers, policies, comments
		`CREATE FUNCTION S.trg_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.d := coalesce(NEW.d, 'trg'); RETURN NEW; END $$;
			CREATE TRIGGER t1_trg BEFORE INSERT ON S.t1 FOR EACH ROW EXECUTE FUNCTION S.trg_fn()`,
		`ALTER TABLE S.t1 DISABLE TRIGGER t1_trg`,
		`ALTER TABLE S.t1 ENABLE ROW LEVEL SECURITY; CREATE POLICY p1 ON S.t1 USING (true)`,
		`COMMENT ON TABLE S.t1 IS 'mirrored table one'; COMMENT ON COLUMN S.t1.b IS 'the b column'`,
		// DDL from a DO block
		`DO $$ BEGIN EXECUTE 'ALTER TABLE ` + schema + `.t1 ADD COLUMN from_do int'; END $$`,
		`INSERT INTO S.t1 (id, a_renamed, b, from_do) VALUES (104, 'do', 1, 4)`,
		// a view that a dropped column takes with it
		`CREATE VIEW S.v1 AS SELECT id, ms_renamed FROM S.t1`,
		`ALTER TABLE S.t1 DROP COLUMN ms_renamed CASCADE`,
		// primary key change
		`ALTER TABLE S.t2 ADD COLUMN k int NOT NULL DEFAULT 0`,
		`ALTER TABLE S.t2 DROP CONSTRAINT t2_pkey, ADD PRIMARY KEY (id, k)`,
		`INSERT INTO S.t2 (id, k, note) VALUES (1, 1, 'same id, new key')`,
		`DELETE FROM S.t1 WHERE id = 100`,
	}
	for _, step := range steps {
		exec(step)
	}

	var srcDescription, dstDescription string
	e2e.EnvWaitFor(s.t, env, 4*time.Minute, "destination schema converges", func() bool {
		var err error
		if srcDescription, err = describeSchema(ctx, srcConn, schema); err != nil {
			return false
		}
		dstDescription, err = describeSchema(ctx, dstConn, schema)
		return err == nil && srcDescription == dstDescription
	})

	// the comparison must not pass vacuously (format() prints booleans as t and f)
	for _, want := range []string{
		"column t1.a_renamed text notnull=t",
		"column t1.b bigint",
		"column t2.f integer notnull=f default=(e * 2) identity= generated=s",
		"constraint t1.t1_b_nonneg CHECK ((b >= 0)) validated=t",
		"constraint t2.t2_pkey PRIMARY KEY (id, k)",
		"constraint t2.t2_t1_fk FOREIGN KEY (t1_id) REFERENCES " + schema + ".t1(id) validated=t",
		"enum mood blue,ok,happy",
		"trigger CREATE TRIGGER t1_trg BEFORE INSERT ON " + schema + ".t1 FOR EACH ROW EXECUTE FUNCTION " +
			schema + ".trg_fn() enabled=D",
		"table t1 rls=t comment=mirrored table one",
	} {
		if !strings.Contains(dstDescription, want) {
			env.Cancel(ctx)
			require.Contains(s.t, dstDescription, want)
		}
	}
	for _, gone := range []string{"rolled_back", "ms_renamed", "t1_b_idx2", "view v1"} {
		if strings.Contains(dstDescription, gone) {
			env.Cancel(ctx)
			require.NotContains(s.t, dstDescription, gone)
		}
	}

	for _, table := range []string{"t1", "t2"} {
		e2e.EnvWaitFor(s.t, env, 2*time.Minute, "destination rows converge: "+table, func() bool {
			srcRows, err := tableRows(ctx, srcConn, schema+"."+table)
			if err != nil {
				return false
			}
			dstRows, err := tableRows(ctx, dstConn, schema+"."+table)
			return err == nil && reflect.DeepEqual(srcRows, dstRows)
		})
	}

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(s.t, env)
}
