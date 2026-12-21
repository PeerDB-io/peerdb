//go:build tilt

package postgres_postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// migrationCase is one table of the migration workload.
type migrationCase struct {
	table string // unquoted table name
	ddl   string // run on the source and on the destination, so both have the same unique and exclusion indexes
	seed  string // source only: the rows the initial load copies
	round string // body of a plpgsql function of the round number r, applying one round of changes on the source
}

const (
	migrationRounds       = 30
	migrationMaxBatchSize = 1000
)

// migrationHelpers are source-only functions the seeds and rounds use.
const migrationHelpers = `
-- big returns ~22 KB of text derived from seed, so it is stored out of line as TOAST
CREATE FUNCTION big(seed text) RETURNS text LANGUAGE sql IMMUTABLE AS
$$ SELECT string_agg(md5(seed || ':' || g), '') FROM generate_series(1, 700) g $$;

-- swap_codes swaps two t_swap rows' unique codes through an intermediate value, as an application would
CREATE FUNCTION swap_codes(x int, y int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE cx text; cy text;
BEGIN
  SELECT code INTO cx FROM t_swap WHERE id = x;
  SELECT code INTO cy FROM t_swap WHERE id = y;
  IF cx IS NULL OR cy IS NULL OR x = y THEN RETURN; END IF;
  UPDATE t_swap SET code = '_tmp' WHERE id = x;
  UPDATE t_swap SET code = cx, v = v + 1 WHERE id = y;
  UPDATE t_swap SET code = cy WHERE id = x;
END $$;`

func migrationCases() []migrationCase {
	cases := []migrationCase{
		// plain churn on a primary key: inserts, updates, deletes
		{
			table: "t_plain",
			ddl:   `CREATE TABLE t_plain (id int PRIMARY KEY, v text, n int)`,
			seed:  `INSERT INTO t_plain SELECT g, md5(g::text), g FROM generate_series(1, 2000) g`,
			round: `
  INSERT INTO t_plain SELECT g, md5(g || ':' || r), r FROM generate_series(100000 * r + 1, 100000 * r + 50) g;
  UPDATE t_plain SET n = n + 1, v = md5(v) WHERE id % 7 = r % 7;
  DELETE FROM t_plain WHERE id % 13 = r % 13 AND id < 100000 * r;`,
		},
		// unchanged TOAST: updates that leave the big column out of the WAL, changed TOAST, insert then update, delete
		{
			table: "t_toast",
			ddl:   `CREATE TABLE t_toast (id int PRIMARY KEY, big text NOT NULL, small int NOT NULL)`,
			seed:  `INSERT INTO t_toast SELECT g, big(g::text), g FROM generate_series(1, 200) g`,
			round: `
  UPDATE t_toast SET small = small + 1 WHERE id % 3 = r % 3;
  UPDATE t_toast SET big = big(id || ':' || r) WHERE id % 17 = r % 17;
  INSERT INTO t_toast VALUES (10000 + r, big('new:' || r), 0);
  UPDATE t_toast SET small = 1 WHERE id = 10000 + r;
  DELETE FROM t_toast WHERE id = (r * 7) % 200 + 1;`,
		},
		// unique swaps through an intermediate value, including chains (x,y) then (y,z)
		{
			table: "t_swap",
			ddl:   `CREATE TABLE t_swap (id int PRIMARY KEY, code text NOT NULL UNIQUE, v int)`,
			seed:  `INSERT INTO t_swap SELECT g, 'c' || g, g FROM generate_series(1, 100) g`,
			round: `
  FOR i IN 1..5 LOOP
    x := 1 + (r * 37 + i * 11) % 100; y := 1 + (r * 53 + i * 29) % 100; z := 1 + (r * 17 + i * 43) % 100;
    PERFORM swap_codes(x, y);
    PERFORM swap_codes(y, z);
  END LOOP;`,
		},
		// primary key moves: to new keys, one row moving twice, and an insert reusing the freed key
		{
			table: "t_pkmove",
			ddl:   `CREATE TABLE t_pkmove (id bigint PRIMARY KEY, v text)`,
			seed:  `INSERT INTO t_pkmove SELECT g, 'v' || g FROM generate_series(1, 500) g`,
			round: `
  UPDATE t_pkmove SET id = 10000000 * r + id WHERE id % 10 = r % 10 AND id < 10000000;
  SELECT id INTO k FROM t_pkmove WHERE id >= 10000000 * r ORDER BY id LIMIT 1;
  IF k IS NOT NULL THEN
    UPDATE t_pkmove SET id = k + 1000000, v = v || '>1' WHERE id = k;
    UPDATE t_pkmove SET id = k + 2000000, v = v || '>2' WHERE id = k + 1000000;
    INSERT INTO t_pkmove VALUES (k, 'reused ' || r);
  END IF;
  UPDATE t_pkmove SET v = v || '.' WHERE id % 3 = r % 3;`,
		},
		// primary key moves on rows whose TOAST column is unchanged, so its value isn't in the WAL
		{
			table: "t_pkmove_toast",
			ddl:   `CREATE TABLE t_pkmove_toast (id bigint PRIMARY KEY, big text NOT NULL, v int)`,
			seed:  `INSERT INTO t_pkmove_toast SELECT g, big(g::text), g FROM generate_series(1, 100) g`,
			round: `
  UPDATE t_pkmove_toast SET id = id + 1000 * r WHERE id % 7 = r % 7 AND id < 1000;
  UPDATE t_pkmove_toast SET v = v + 1 WHERE id % 5 = r % 5;`,
		},
		// replica identity FULL without a primary key, with duplicate rows: change or delete one of several copies
		{
			table: "t_full_nopk",
			ddl: `CREATE TABLE t_full_nopk (a int, b text);
				ALTER TABLE t_full_nopk REPLICA IDENTITY FULL`,
			seed: `INSERT INTO t_full_nopk SELECT g % 50, 'b' || (g % 50) FROM generate_series(1, 200) g`,
			round: `
  UPDATE t_full_nopk SET b = b || 'u' WHERE ctid = (SELECT ctid FROM t_full_nopk WHERE a = r % 50 ORDER BY b LIMIT 1);
  DELETE FROM t_full_nopk WHERE ctid = (SELECT ctid FROM t_full_nopk WHERE a = (r + 7) % 50 ORDER BY b LIMIT 1);
  INSERT INTO t_full_nopk VALUES (r % 50, 'b' || (r % 50)), (r % 50, 'b' || (r % 50));`,
		},
		// replica identity FULL with a primary key, with an occasional TOAST value
		{
			table: "t_full_pk",
			ddl: `CREATE TABLE t_full_pk (id int PRIMARY KEY, v text, big text);
				ALTER TABLE t_full_pk REPLICA IDENTITY FULL`,
			seed: `INSERT INTO t_full_pk SELECT g, 'v' || g, CASE WHEN g % 10 = 0 THEN big(g::text) END FROM generate_series(1, 300) g`,
			round: `
  UPDATE t_full_pk SET v = v || r WHERE id % 11 = r % 11;
  UPDATE t_full_pk SET big = big(id || ':' || r) WHERE id = (r * 13) % 300 + 1;
  DELETE FROM t_full_pk WHERE id = (r * 17) % 300 + 1;`,
		},
		// composite primary key: every row of one a moves to new b values, and two rows swap their unique u
		{
			table: "t_composite",
			ddl:   `CREATE TABLE t_composite (a int, b int, u int NOT NULL UNIQUE, v text, PRIMARY KEY (a, b))`,
			seed:  `INSERT INTO t_composite SELECT g / 10, g % 10, g, 'v' || g FROM generate_series(1, 300) g`,
			round: `
  UPDATE t_composite SET b = b + 100 WHERE a = r % 30;
  SELECT u INTO x FROM t_composite ORDER BY a, b LIMIT 1 OFFSET (r * 3) % 290;
  SELECT u INTO y FROM t_composite ORDER BY a, b LIMIT 1 OFFSET (r * 5 + 1) % 290;
  IF x <> y THEN
    UPDATE t_composite SET u = -x WHERE u = x;
    UPDATE t_composite SET u = x WHERE u = y;
    UPDATE t_composite SET u = y WHERE u = -x;
  END IF;`,
		},
		// replica identity USING INDEX: deletes and key changes carry only u, not the primary key
		{
			table: "t_ri_index",
			ddl: `CREATE TABLE t_ri_index (id int PRIMARY KEY, u int NOT NULL, v text);
				CREATE UNIQUE INDEX t_ri_index_u ON t_ri_index (u);
				ALTER TABLE t_ri_index REPLICA IDENTITY USING INDEX t_ri_index_u`,
			seed: `INSERT INTO t_ri_index SELECT g, g * 10, 'v' || g FROM generate_series(1, 300) g`,
			round: `
  DELETE FROM t_ri_index WHERE id % 23 = r % 23;
  UPDATE t_ri_index SET u = u + 1000000 WHERE id % 9 = r % 9;
  UPDATE t_ri_index SET v = v || r WHERE id % 4 = r % 4;
  INSERT INTO t_ri_index VALUES (1000 + r, -r, 'new');`,
		},
		// mixed-case table and column names
		{
			table: "MixedCase",
			ddl:   `CREATE TABLE "MixedCase" ("Id" int PRIMARY KEY, "Val" text, "Num" int)`,
			seed:  `INSERT INTO "MixedCase" SELECT g, 'v' || g, g FROM generate_series(1, 300) g`,
			round: `
  UPDATE "MixedCase" SET "Num" = "Num" + 1, "Val" = "Val" || 'x' WHERE "Id" % 6 = r % 6;
  INSERT INTO "MixedCase" VALUES (1000 + r, 'new', r);
  DELETE FROM "MixedCase" WHERE "Id" = r * 3;`,
		},
		// GENERATED ALWAYS identity primary key, which the destination must accept explicit values for
		{
			table: "t_identity",
			ddl:   `CREATE TABLE t_identity (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)`,
			seed:  `INSERT INTO t_identity (v) SELECT 'v' || g FROM generate_series(1, 300) g`,
			round: `
  INSERT INTO t_identity (v) VALUES ('round ' || r);
  UPDATE t_identity SET v = v || '!' WHERE id % 8 = r % 8;
  DELETE FROM t_identity WHERE id = r * 5;`,
		},
		// exclusion constraint: two bookings of a room swap slots through a free slot
		{
			table: "t_exclusion",
			ddl: `CREATE TABLE t_exclusion (id int PRIMARY KEY, room int NOT NULL, during int4range NOT NULL,
				EXCLUDE USING gist (room WITH =, during WITH &&))`,
			seed: `INSERT INTO t_exclusion SELECT g, g % 10, int4range(g * 10, g * 10 + 5) FROM generate_series(1, 200) g`,
			round: `
  x := (r * 3) % 180 + 1; y := x + 10;
  SELECT during INTO rx FROM t_exclusion WHERE id = x;
  SELECT during INTO ry FROM t_exclusion WHERE id = y;
  UPDATE t_exclusion SET during = int4range(-1000 - r, -999 - r) WHERE id = x;
  UPDATE t_exclusion SET during = rx WHERE id = y;
  UPDATE t_exclusion SET during = ry WHERE id = x;`,
		},
		// user columns named like PeerDB's own _peerdb_ columns
		{
			table: "t_peerdb_cols",
			ddl:   `CREATE TABLE t_peerdb_cols (id int PRIMARY KEY, _peerdb_record_type int, _peerdb_x text)`,
			seed:  `INSERT INTO t_peerdb_cols SELECT g, g, 'x' || g FROM generate_series(1, 200) g`,
			round: `
  UPDATE t_peerdb_cols SET _peerdb_x = _peerdb_x || r, _peerdb_record_type = r WHERE id % 5 = r % 5;
  DELETE FROM t_peerdb_cols WHERE id = r * 4;
  INSERT INTO t_peerdb_cols VALUES (1000 + r, 2, 'new');`,
		},
		// assorted types, including NULLs: jsonb, json (kept verbatim), arrays, timestamptz, numeric
		{
			table: "t_types",
			ddl:   `CREATE TABLE t_types (id int PRIMARY KEY, j jsonb, js json, arr int[], ts timestamptz, num numeric(20, 5))`,
			seed: `INSERT INTO t_types SELECT g, jsonb_build_object('k', g, 'a', jsonb_build_array(g, 'x')),
				json_build_object('k', g), CASE WHEN g % 10 <> 0 THEN ARRAY[g, g + 1] END,
				'2026-01-01'::timestamptz + g * interval '1 hour', g / 7.0 FROM generate_series(1, 200) g`,
			round: `
  UPDATE t_types SET j = j || jsonb_build_object('r', r), js = json_build_object('r', r, 'prev', js),
    arr = arr || r, ts = ts + interval '1 day', num = num * 2 WHERE id % 4 = r % 4;`,
		},
		// deferrable unique index: two rows swap codes directly, checked at commit
		{
			table: "t_deferrable",
			ddl:   `CREATE TABLE t_deferrable (id int PRIMARY KEY, code text NOT NULL UNIQUE DEFERRABLE INITIALLY DEFERRED)`,
			seed:  `INSERT INTO t_deferrable SELECT g, 'c' || g FROM generate_series(1, 100) g`,
			round: `
  x := 1 + (r * 7) % 100; y := 1 + (r * 11) % 100;
  IF x <> y THEN
    SELECT code INTO cx FROM t_deferrable WHERE id = x;
    SELECT code INTO cy FROM t_deferrable WHERE id = y;
    UPDATE t_deferrable SET code = cy WHERE id = x;
    UPDATE t_deferrable SET code = cx WHERE id = y;
  END IF;`,
		},
		// partial unique index: every code has one live and one dead row; live rows swap codes through an
		// intermediate, and a code is handed over from its live row to its dead row
		{
			table: "t_partial",
			ddl: `CREATE TABLE t_partial (id int PRIMARY KEY, code text NOT NULL, live bool NOT NULL);
				CREATE UNIQUE INDEX t_partial_code ON t_partial (code) WHERE live`,
			seed: `INSERT INTO t_partial SELECT g, 'c' || ((g - 1) % 60 + 1), g <= 60 FROM generate_series(1, 120) g`,
			round: `
  cx := 'c' || (1 + (r * 3) % 60); cy := 'c' || (1 + (r * 7) % 60);
  IF cx <> cy THEN
    SELECT id INTO x FROM t_partial WHERE live AND code = cx;
    SELECT id INTO y FROM t_partial WHERE live AND code = cy;
    UPDATE t_partial SET code = '_tmp' WHERE id = x;
    UPDATE t_partial SET code = cx WHERE id = y;
    UPDATE t_partial SET code = cy WHERE id = x;
  END IF;
  cx := 'c' || (1 + (r * 13) % 60);
  UPDATE t_partial SET live = false WHERE live AND code = cx RETURNING id INTO x;
  UPDATE t_partial SET live = true WHERE NOT live AND code = cx AND id <> x;`,
		},
	}

	// filler tables, so a batch spans many tables: inserts, updates, deletes and a key move each round
	for i := 1; i <= 20; i++ {
		table := fmt.Sprintf("t_f%02d", i)
		cases = append(cases, migrationCase{
			table: table,
			ddl:   fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, v text, n int)`, table),
			seed:  fmt.Sprintf(`INSERT INTO %s SELECT g, md5(g::text), g FROM generate_series(1, 500) g`, table),
			round: fmt.Sprintf(`
  INSERT INTO %[1]s SELECT g, md5(g || ':' || r), r FROM generate_series(100000 * r + 1, 100000 * r + 20) g;
  UPDATE %[1]s SET n = n + 1 WHERE id %% 9 = r %% 9;
  DELETE FROM %[1]s WHERE id %% 31 = r %% 31 AND id < 1000;
  UPDATE %[1]s SET id = id + 50000000 WHERE id = (r * 37 + %[2]d) %% 500 + 1;`, table, i),
		})
	}
	return cases
}

// Test_Migration_Workload_PG runs a PG to PG mirror, with the PG type system, from a source schema to a
// separate destination cluster whose tables were created up front with the same unique and exclusion indexes.
// After the initial load it applies rounds of changes covering the tricky replication cases (TOAST, unique and
// exclusion swaps, key moves, replica identities, ...) across ~35 tables in small batches, and requires every
// destination table to match its source exactly. Rounds alternate between one source transaction and one
// transaction per table, and every value is derived from the round number, so a failure reproduces.
func (s PeerFlowE2ETestSuitePG) Test_Migration_Workload_PG() {
	ctx := s.t.Context()
	schema := "e2e_test_" + s.suffix
	cases := migrationCases()

	// destination: the same schema name on the secondary cluster
	dstCfg := internal.GetSecondaryPostgresConfigFromEnv()
	dst, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s",
		dstCfg.Host, dstCfg.Port, dstCfg.User, dstCfg.Password, dstCfg.Database))
	require.NoError(s.t, err, "failed to connect to the secondary postgres (postgres2 tilt resource running?)")
	s.t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := dst.Exec(cleanupCtx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			s.t.Logf("failed to drop destination schema %s: %v", schema, err)
		}
		dst.Close(cleanupCtx)
	})
	dstPeerName := "mig_workload_dst_" + s.suffix
	e2e.CreatePeer(s.t, &protos.Peer{
		Name:   dstPeerName,
		Type:   protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{PostgresConfig: dstCfg},
	})

	src := s.Conn()
	searchPath := fmt.Sprintf("SET search_path TO %s, public; SET TimeZone TO 'UTC'", schema)
	for _, conn := range []*pgx.Conn{src, dst} {
		_, err := conn.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS btree_gist")
		require.NoError(s.t, err)
	}
	_, err = dst.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(s.t, err)
	for _, conn := range []*pgx.Conn{src, dst} {
		_, err := conn.Exec(ctx, searchPath)
		require.NoError(s.t, err)
	}

	_, err = src.Exec(ctx, migrationHelpers)
	require.NoError(s.t, err)
	tableMappings := make([]*protos.TableMapping, 0, len(cases))
	tables := make([]string, 0, len(cases))
	for i, c := range cases {
		for _, conn := range []*pgx.Conn{src, dst} {
			_, err := conn.Exec(ctx, c.ddl)
			require.NoError(s.t, err, "create %s", c.table)
		}
		// PeerDB leaves an existing destination table as it is, so add the column it would have created
		_, err = dst.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN "_PEERDB_SYNCED_AT" TIMESTAMP DEFAULT CURRENT_TIMESTAMP`,
			common.QuoteIdentifier(c.table)))
		require.NoError(s.t, err)
		_, err = src.Exec(ctx, c.seed)
		require.NoError(s.t, err, "seed %s", c.table)
		_, err = src.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION round_%02d(r int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE k bigint; x int; y int; z int; cx text; cy text; rx int4range; ry int4range;
BEGIN %s
END $$`, i, c.round))
		require.NoError(s.t, err, "round function for %s", c.table)
		tableMappings = append(tableMappings, &protos.TableMapping{
			SourceTableIdentifier:      schema + "." + c.table,
			DestinationTableIdentifier: schema + "." + c.table,
		})
		tables = append(tables, c.table)
	}

	flowJobName := s.attachSuffix("test_mig_workload")
	config := &protos.FlowConnectionConfigs{
		FlowJobName:        flowJobName,
		SourceName:         e2e.GeneratePostgresPeer(s.t).Name,
		DestinationName:    dstPeerName,
		TableMappings:      tableMappings,
		DoInitialSnapshot:  true,
		System:             protos.TypeSystem_PG,
		SyncedAtColName:    "_PEERDB_SYNCED_AT",
		MaxBatchSize:       migrationMaxBatchSize,
		IdleTimeoutSeconds: 5,
	}
	cmp := &migrationComparer{s: s, src: src, dst: dst, tables: tables, flowJobName: flowJobName}

	start := time.Now()
	tc := e2e.NewTemporalClient(s.t)
	env := e2e.ExecutePeerflow(s.t, tc, config)
	e2e.SetupCDCFlowStatusQuery(s.t, env, config)
	cmp.waitForMatch(env, "initial load", 5*time.Minute)
	s.t.Logf("initial load matched after %s", time.Since(start).Round(time.Second))

	workloadStart := time.Now()
	for r := 1; r <= migrationRounds; r++ {
		if r%2 == 1 {
			// the whole round in one transaction
			tx, err := src.Begin(ctx)
			e2e.EnvNoError(s.t, env, err)
			for i := range cases {
				_, err := tx.Exec(ctx, fmt.Sprintf("SELECT round_%02d($1)", i), r)
				e2e.EnvNoError(s.t, env, err)
			}
			e2e.EnvNoError(s.t, env, tx.Commit(ctx))
		} else {
			// one transaction per table
			for i := range cases {
				_, err := src.Exec(ctx, fmt.Sprintf("SELECT round_%02d($1)", i), r)
				e2e.EnvNoError(s.t, env, err)
			}
		}
	}
	s.t.Logf("%d rounds applied in %s", migrationRounds, time.Since(workloadStart).Round(time.Second))

	cmp.waitForMatch(env, "CDC", 8*time.Minute)
	s.t.Logf("CDC matched %s after the first round; %s in all", time.Since(workloadStart).Round(time.Second),
		time.Since(start).Round(time.Second))

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(s.t, env)
}

// migrationComparer compares each table's source columns between the source and the destination, ignoring
// the destination's _PEERDB_SYNCED_AT.
type migrationComparer struct {
	s           PeerFlowE2ETestSuitePG
	src         *pgx.Conn
	dst         *pgx.Conn
	flowJobName string
	tables      []string
	columns     map[string]string
}

func (m *migrationComparer) selectQuery(table string) (string, error) {
	if m.columns == nil {
		m.columns = make(map[string]string, len(m.tables))
	}
	if _, ok := m.columns[table]; !ok {
		var cols string
		if err := m.src.QueryRow(m.s.t.Context(), `SELECT string_agg(quote_ident(attname), ',' ORDER BY attnum)
			FROM pg_attribute WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped`,
			common.QuoteIdentifier(table)).Scan(&cols); err != nil {
			return "", err
		}
		m.columns[table] = cols
	}
	return fmt.Sprintf("SELECT %s FROM %s", m.columns[table], common.QuoteIdentifier(table)), nil
}

type tableDiff struct {
	table            string
	srcRows, dstRows int64
}

// digests returns the tables whose row count or content differ.
func (m *migrationComparer) digests() ([]tableDiff, error) {
	ctx := m.s.t.Context()
	var diffs []tableDiff
	for _, table := range m.tables {
		query, err := m.selectQuery(table)
		if err != nil {
			return nil, err
		}
		digest := fmt.Sprintf(`SELECT count(*), coalesce(md5(string_agg(r::text, E'\n' ORDER BY r::text COLLATE "C")), '')
			FROM (%s) r`, query)
		var srcCount, dstCount int64
		var srcMD5, dstMD5 string
		if err := m.src.QueryRow(ctx, digest).Scan(&srcCount, &srcMD5); err != nil {
			return nil, fmt.Errorf("source %s: %w", table, err)
		}
		if err := m.dst.QueryRow(ctx, digest).Scan(&dstCount, &dstMD5); err != nil {
			return nil, fmt.Errorf("destination %s: %w", table, err)
		}
		if srcCount != dstCount || srcMD5 != dstMD5 {
			diffs = append(diffs, tableDiff{table: table, srcRows: srcCount, dstRows: dstCount})
		}
	}
	return diffs, nil
}

// rowDiff describes how a table differs: the rows only on one side, counting duplicates.
func (m *migrationComparer) rowDiff(table string) string {
	ctx := m.s.t.Context()
	query, err := m.selectQuery(table)
	if err != nil {
		return err.Error()
	}
	rows := func(conn *pgx.Conn) (map[string]int, error) {
		res, err := conn.Query(ctx, fmt.Sprintf("SELECT r::text FROM (%s) r", query))
		if err != nil {
			return nil, err
		}
		texts, err := pgx.CollectRows(res, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		counts := make(map[string]int, len(texts))
		for _, text := range texts {
			counts[text]++
		}
		return counts, nil
	}
	srcRows, err := rows(m.src)
	if err != nil {
		return "source: " + err.Error()
	}
	dstRows, err := rows(m.dst)
	if err != nil {
		return "destination: " + err.Error()
	}
	only := func(a, b map[string]int) []string {
		var out []string
		for text, n := range a {
			for range n - b[text] {
				if len(text) > 160 {
					text = text[:160] + "..."
				}
				out = append(out, text)
			}
		}
		slices.Sort(out)
		return out
	}
	var sb strings.Builder
	for _, side := range []struct {
		name string
		rows []string
	}{{"only on source", only(srcRows, dstRows)}, {"only on destination", only(dstRows, srcRows)}} {
		fmt.Fprintf(&sb, "\n    %d rows %s", len(side.rows), side.name)
		for _, text := range side.rows[:min(len(side.rows), 5)] {
			fmt.Fprintf(&sb, "\n      %s", text)
		}
	}
	return sb.String()
}

// flowErrors returns the flow's latest errors from the catalog, which explain a destination that stopped catching up.
func (m *migrationComparer) flowErrors() string {
	ctx := m.s.t.Context()
	catalog, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	if err != nil {
		return err.Error()
	}
	res, err := catalog.Query(ctx, `SELECT error_type || ': ' || left(error_message, 500) FROM peerdb_stats.flow_errors
		WHERE flow_name = $1 AND error_type <> 'info' ORDER BY id DESC LIMIT 5`, m.flowJobName)
	if err != nil {
		return err.Error()
	}
	errs, err := pgx.CollectRows(res, pgx.RowTo[string])
	if err != nil {
		return err.Error()
	}
	if len(errs) == 0 {
		return "none"
	}
	return "\n  " + strings.Join(errs, "\n  ")
}

// waitForMatch waits until every table matches, and otherwise fails with how each differing table differs.
func (m *migrationComparer) waitForMatch(env e2e.WorkflowRun, reason string, timeout time.Duration) {
	t := m.s.t
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		diffs, err := m.digests()
		if err == nil && len(diffs) == 0 {
			return
		}
		if time.Now().After(deadline) {
			var sb strings.Builder
			if err != nil {
				fmt.Fprintf(&sb, "\ncompare failed: %v", err)
			}
			for _, diff := range diffs {
				fmt.Fprintf(&sb, "\n  %s: source %d rows, destination %d rows%s",
					diff.table, diff.srcRows, diff.dstRows, m.rowDiff(diff.table))
			}
			env.Cancel(t.Context())
			t.Fatalf("%s: destination doesn't match the source after %s:%s\nflow errors: %s",
				reason, timeout, sb.String(), m.flowErrors())
		}
		time.Sleep(2 * time.Second)
	}
}
