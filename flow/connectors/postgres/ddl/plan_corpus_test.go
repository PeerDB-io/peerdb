package ddl

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// corpusStep is one line of a corpus fixture: the messages captured for one step of
// ddl-research/corpus.sql (testdata/corpus_pg17.jsonl.gz is the Postgres 17 run).
type corpusStep struct {
	Step     string     `json:"step"`
	Desc     string     `json:"desc"`
	SQL      string     `json:"sql"`
	Messages []*Message `json:"messages"`
	OK       bool       `json:"ok"`
}

// corpusResolver mirrors app.t1, app.t2 and app.parent (by their oids in the Postgres 17
// fixture) to tables of the same name.
var corpusResolver = mapResolver{
	16424: {DestinationTable: "app.t1"},
	16432: {DestinationTable: "app.t2"},
	16439: {DestinationTable: "app.parent"},
}

var rewrittenString = regexp.MustCompile(`"rewritten": "(\d+)"`)

func loadCorpus(t *testing.T) []corpusStep {
	t.Helper()
	path := os.Getenv("PEERDB_DDL_CORPUS")
	if path == "" {
		path = "testdata/corpus_pg17.jsonl.gz"
	}
	f, err := os.Open(path) //nolint:gosec // test fixture path from the environment
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })
	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		require.NoError(t, err)
		r = gz
	}
	var steps []corpusStep
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var s corpusStep
		// these fixtures were captured with rewritten rendered as a JSON string (rewrites->>oid)
		line := rewrittenString.ReplaceAll(sc.Bytes(), []byte(`"rewritten": $1`))
		require.NoError(t, json.Unmarshal(line, &s))
		steps = append(steps, s)
	}
	require.NoError(t, sc.Err())
	return steps
}

type plannedStep struct {
	Step  string `json:"step"`
	Plans []Plan `json:"plans"`
}

// planCorpus plans every message of the corpus. With PEERDB_DDL_PLAN_DUMP set, it also writes
// the plans there as JSON, for ddl-research/plan-check, which applies them to a live destination.
func planCorpus(t *testing.T) map[string][]Plan {
	t.Helper()
	plans := make(map[string][]Plan)
	var dump []plannedStep
	steps := loadCorpus(t)
	resolver := corpusResolver
	if os.Getenv("PEERDB_DDL_CORPUS") != "" {
		// another run of the corpus: find the mirrored tables' oids by their first-seen names
		resolver = mapResolver{}
		seen := map[string]bool{}
		for _, s := range steps {
			for _, msg := range s.Messages {
				for _, tc := range msg.Tables {
					st := tc.Pre
					if st == nil {
						st = tc.Post
					}
					if st != nil && !seen[st.QName] && slices.Contains([]string{"app.t1", "app.t2", "app.parent"}, st.QName) {
						seen[st.QName] = true
						resolver[tc.OID] = Target{DestinationTable: st.QName}
					}
				}
			}
		}
	}
	for _, s := range steps {
		ps := make([]Plan, 0, len(s.Messages))
		for _, msg := range s.Messages {
			plan, err := PlanMessage(msg, resolver)
			require.NoError(t, err, "step %s", s.Step)
			ps = append(ps, plan)
		}
		plans[s.Step] = ps
		dump = append(dump, plannedStep{Step: s.Step, Plans: ps})
	}
	if out := os.Getenv("PEERDB_DDL_PLAN_DUMP"); out != "" {
		b, err := json.MarshalIndent(dump, "", " ") //nolint:musttag // the Go field names are the dump format
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(out, b, 0o600)) //nolint:gosec // dump path from the environment
	}
	return plans
}

// TestPlanCorpus plans every captured message of the corpus and checks the statements of the
// key steps (without the guarded "ensure" statements, checked once for step 093).
func TestPlanCorpus(t *testing.T) {
	plans := planCorpus(t)
	if os.Getenv("PEERDB_DDL_CORPUS") != "" {
		return // another run of the corpus: only plan it
	}
	for _, tc := range []struct {
		step  string
		want  [][]string // per message
		pages []int      // number of page notices per message
	}{
		{
			step: "012", pages: []int{1},
			want: [][]string{{`ALTER TABLE app.t1 ADD COLUMN "created_at" timestamp with time zone DEFAULT clock_timestamp()`}},
		},
		{step: "013", want: [][]string{{`ALTER TABLE app.t1 RENAME COLUMN "a" TO "a_renamed"`}}},
		{step: "015", want: [][]string{{`ALTER TABLE app.t1 ALTER COLUMN "b" TYPE bigint USING "b"::bigint`}}, pages: []int{1}},
		{step: "017", want: [][]string{{`ALTER TABLE app.t1 DROP COLUMN IF EXISTS "created_at"`}, nil}},
		// the destination computes the stored generated column itself: no page
		{step: "019", want: [][]string{{
			`ALTER TABLE app.t2 ALTER COLUMN "note" TYPE character varying(200) USING "note"::character varying(200)`,
			`ALTER TABLE app.t2 ADD COLUMN "e" integer`,
			`ALTER TABLE app.t2 ADD COLUMN "f" integer GENERATED ALWAYS AS ((e * 2)) STORED`,
		}}},
		{step: "040", want: [][]string{{`ALTER TABLE app.t1 ADD CONSTRAINT "t1_b_pos" CHECK ((b >= 0))`}}},
		{step: "041", want: [][]string{{`ALTER TABLE app.t2 ADD CONSTRAINT "t2_t1_fk" FOREIGN KEY (t1_id) REFERENCES app.t1(id) NOT VALID`}}},
		{step: "042", want: [][]string{{`ALTER TABLE app.t2 VALIDATE CONSTRAINT "t2_t1_fk"`}}},
		{step: "043", want: [][]string{
			{`CREATE UNIQUE INDEX IF NOT EXISTS "t2_seq_uidx" ON app.t2 USING btree (seq_id)`},
			{`DROP INDEX IF EXISTS "app"."t2_seq_uidx"`, `ALTER TABLE app.t2 ADD CONSTRAINT "t2_seq_uq" UNIQUE (seq_id)`},
		}},
		{step: "044", want: [][]string{{`ALTER TABLE app.t1 RENAME CONSTRAINT "t1_b_pos" TO "t1_b_nonneg"`}}},
		{step: "045", want: [][]string{{`ALTER TABLE app.t1 DROP CONSTRAINT IF EXISTS "t1_b_nonneg"`}, nil}},
		{step: "046", want: [][]string{nil, {`ALTER TABLE app.t2 ADD CONSTRAINT "t2_excl" EXCLUDE USING gist (seq_id WITH =)`}}},
		{step: "047", want: [][]string{{
			`ALTER TABLE app.t2 DROP CONSTRAINT IF EXISTS "t2_pkey"`,
			`ALTER TABLE app.t2 ADD CONSTRAINT "t2_pkey" PRIMARY KEY (id, seq_id)`,
		}, nil}},
		// the mirrored table's own rename and SET SCHEMA are not applied (only a notice)
		{step: "050", want: [][]string{nil}},
		{step: "053", want: [][]string{nil, nil}},
		{step: "054", want: [][]string{nil, nil}},
		// identity values numbered by the source's rewrite may differ on the destination
		{step: "020", pages: []int{1}, want: [][]string{{
			`ALTER TABLE app.t2 ADD COLUMN "seq_id" integer GENERATED BY DEFAULT AS IDENTITY NOT NULL`,
		}}},
		{step: "070", want: [][]string{nil, {`ALTER TABLE app.t1 ADD COLUMN "mood" app.mood`}}},
		{step: "071", want: [][]string{{"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'happy' AFTER 'ok'"}}},
		{step: "073", want: [][]string{{"ALTER TYPE app.mood RENAME VALUE 'sad' TO 'blue'"}}},
		{step: "074", want: [][]string{nil, nil}},
		{step: "075", want: [][]string{{`ALTER DOMAIN app.posint ADD CONSTRAINT "posint_lt" CHECK ((VALUE < 1000000))`}}},
		{step: "076", want: [][]string{{`ALTER TABLE app.t1 ADD COLUMN "p" app.pt`, `ALTER TABLE app.t1 ADD COLUMN "q" app.posint`}}},
		{step: "077", want: [][]string{nil}}, // capture reports no type for ALTER TYPE on a composite
		{step: "081", want: [][]string{{
			"ALTER SEQUENCE app.s1 AS bigint INCREMENT BY 5 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1000 CACHE 1 NO CYCLE",
		}}},
		{step: "091", want: [][]string{{
			`ALTER TABLE app.t1 ADD CONSTRAINT "t1_ok" CHECK (app.is_ok((b)::integer))`,
			`ALTER SEQUENCE app.s1 OWNED BY app.t1."b"`, // from 081, seen on the next message about app.t1
		}}},
		{step: "093", want: [][]string{
			{
				"CREATE OR REPLACE FUNCTION app.trg_fn()\n RETURNS trigger\n LANGUAGE plpgsql\n" +
					"AS $function$ BEGIN NEW.d := coalesce(NEW.d, 'trg'); RETURN NEW; END $function$",
			},
			{"CREATE TRIGGER t1_trg BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION app.trg_fn()"},
		}},
		{step: "094", want: [][]string{{`ALTER TABLE app.t1 DISABLE TRIGGER "t1_trg"`}}},
		{step: "102", want: [][]string{{
			"CREATE OR REPLACE VIEW app.v1 AS SELECT id,\n    a_renamed,\n    b\n   FROM app.t1\n  WHERE (b > 0)",
		}}},
		{step: "110", want: [][]string{
			{"ALTER TABLE app.t1 ENABLE ROW LEVEL SECURITY"},
			{`CREATE POLICY "p1" ON app.t1 AS PERMISSIVE FOR ALL TO PUBLIC USING (true)`},
		}},
		{step: "111", want: [][]string{
			{`GRANT SELECT ON TABLE app.t1 TO "ddl_reader"`},
			{`REVOKE SELECT ON TABLE app.t1 FROM "ddl_reader"`},
		}},
		{step: "126", want: [][]string{
			{`ALTER TABLE app.t1 ADD COLUMN "MixedCase Col" integer`},
			{`ALTER TABLE app.t1 RENAME COLUMN "MixedCase Col" TO "weird""quote"`},
		}},
		{step: "127", want: [][]string{
			{
				"DROP VIEW IF EXISTS app.v1", `DROP INDEX IF EXISTS "app"."t1_lower_a_idx"`,
				`ALTER TABLE app.t1 DROP COLUMN IF EXISTS "a_renamed"`,
			},
			nil,
		}},
		{step: "130", want: [][]string{nil, nil}, pages: []int{1, 0}},
		{step: "141", want: [][]string{{`ALTER TABLE app.t1 DROP COLUMN IF EXISTS "p"`, "DROP TYPE IF EXISTS app.pt"}}},
		{step: "142", want: [][]string{{`ALTER TABLE app.t1 DROP CONSTRAINT IF EXISTS "t1_ok"`, "DROP FUNCTION IF EXISTS app.is_ok(integer)"}}},
	} {
		t.Run(tc.step, func(t *testing.T) {
			ps := plans[tc.step]
			require.Len(t, ps, len(tc.want))
			for i, plan := range ps {
				require.Equal(t, tc.want[i], diffSQLs(plan), "message %d", i)
				wantPages := 0
				if tc.pages != nil {
					wantPages = tc.pages[i]
				}
				require.Len(t, pages(plan), wantPages, "message %d", i)
			}
		})
	}

	// the dependencies of app.t1 once it uses types, functions and a sequence
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE TYPE app.mood AS ENUM ('blue', 'ok', 'happy')",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'blue' BEFORE 'ok'",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'ok' AFTER 'blue'",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'happy' AFTER 'ok'",
		`CREATE TYPE app.pt AS ("x" integer, "y" integer, "z" integer)`,
		`CREATE DOMAIN app.posint AS integer CONSTRAINT "posint_check" CHECK ((VALUE > 0)) CONSTRAINT "posint_lt" CHECK ((VALUE < 1000000))`,
		"CREATE OR REPLACE FUNCTION app.is_ok(integer)\n RETURNS boolean\n LANGUAGE sql\n IMMUTABLE\nAS $function$ SELECT $1 > -1 $function$",
		"CREATE OR REPLACE FUNCTION app.trg_fn()\n RETURNS trigger\n LANGUAGE plpgsql\n" +
			"AS $function$ BEGIN NEW.d := coalesce(NEW.d, 'trg'); RETURN NEW; END $function$",
		"CREATE SEQUENCE IF NOT EXISTS app.s1 AS bigint INCREMENT BY 5 MINVALUE 1 MAXVALUE 9223372036854775807 " +
			"START WITH 1000 CACHE 1 NO CYCLE",
		"CREATE TRIGGER t1_trg BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION app.trg_fn()",
	}, sqls(Plan{Statements: plans["093"][1].Statements}))

	// the rename and SET SCHEMA steps of app.t2 only report that the destination keeps its name
	for _, sm := range []struct {
		step string
		msg  int
		from string
		to   string
	}{
		{"050", 0, "app.t2", "app.t2_renamed"},
		{"053", 1, "app.t2_renamed", "app2.t2_renamed"},
		{"054", 0, "app2.t2_renamed", "app.t2_renamed"},
		{"054", 1, "app.t2_renamed", "app.t2"},
	} {
		require.Equal(t, []string{sm.from + " was renamed or moved to " + sm.to +
			" on the source; the destination table app.t2 keeps its name"}, infos(plans[sm.step][sm.msg]), sm.step)
	}

	// planning is deterministic
	require.Equal(t, plans, planCorpus(t))

	// every statement is guarded or uses IF [NOT] EXISTS
	for step, ps := range plans {
		for _, plan := range ps {
			for _, st := range plan.Statements {
				t.Run(step, func(t *testing.T) { requireIdempotentForm(t, st) })
			}
		}
	}
}

// TestPlanCorpusIdempotent plans every captured message as if the destination were already at
// its post state (Pre = Post): no table, index, constraint, trigger, policy, privilege or type
// change may come out, only guarded statements that find nothing to do (ensuring dependencies,
// re-stating standalone function and sequence definitions, drops with IF EXISTS), and no page
// the real plan does not have.
func TestPlanCorpusIdempotent(t *testing.T) {
	plans := planCorpus(t)
	for _, s := range loadCorpus(t) {
		for i, msg := range s.Messages {
			atPost := *msg
			atPost.Tables = make([]TableChange, 0, len(msg.Tables))
			for _, tc := range msg.Tables {
				atPost.Tables = append(atPost.Tables, TableChange{OID: tc.OID, Pre: tc.Post, Post: tc.Post})
			}
			atPost.Types = make([]TypeChange, 0, len(msg.Types))
			for _, tc := range msg.Types {
				atPost.Types = append(atPost.Types, TypeChange{OID: tc.OID, Pre: tc.Post, Post: tc.Post})
			}
			plan, err := PlanMessage(&atPost, corpusResolver)
			require.NoError(t, err)
			for _, st := range plan.Statements {
				require.True(t, noopAtPost(st), "step %s message %d: %s", s.Step, i, st.SQL)
			}
			for _, page := range pages(plan) {
				require.Contains(t, pages(plans[s.Step][i]), page, "step %s message %d", s.Step, i)
			}
		}
	}
}

// noopAtPost reports whether a statement does nothing on a destination already at the post
// state of its message.
func noopAtPost(st Statement) bool {
	sql := st.SQL
	switch {
	case st.OnlyIfMissing != nil && st.OnlyIfExists == nil && ensureKinds[st.OnlyIfMissing.Kind]:
		return true // creates a missing dependency
	case st.Hoist && strings.Contains(sql, " ADD VALUE IF NOT EXISTS "):
		return true
	case strings.HasPrefix(sql, "DROP ") && strings.Contains(sql, " IF EXISTS "):
		return true // the source dropped it, so it is gone at post
	case st.OnlyIfExists != nil && st.OnlyIfExists.Kind == KindFunction && strings.HasPrefix(sql, "CREATE OR REPLACE FUNCTION "):
		return true // re-states the post definition
	case st.OnlyIfExists != nil && st.OnlyIfExists.Kind == KindRelation && strings.HasPrefix(sql, "ALTER SEQUENCE "):
		return true // re-states the post parameters
	case strings.HasPrefix(sql, "REFRESH MATERIALIZED VIEW "):
		return true
	case strings.HasPrefix(sql, "COMMENT ON TYPE ") || strings.HasPrefix(sql, "COMMENT ON DOMAIN "):
		return true // the comment of an ensured type
	}
	return false
}
