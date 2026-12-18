package ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func sqls(plan Plan) []string {
	out := make([]string, 0, len(plan.Statements))
	for _, st := range plan.Statements {
		out = append(out, st.SQL)
	}
	return out
}

// ensureKinds are the guard kinds of the "ensure" statements of step (b).
var ensureKinds = map[ObjectKind]bool{
	KindSchema: true, KindExtension: true, KindType: true, KindFunction: true, KindRelation: true,
}

func isEnsure(st Statement) bool {
	return st.OnlyIfMissing != nil && st.OnlyIfExists == nil && ensureKinds[st.OnlyIfMissing.Kind]
}

// diffSQLs drops the guarded "ensure" statements of step (b), leaving what the message changed.
func diffSQLs(plan Plan) []string {
	var out []string
	ensured := make(map[string]bool)
	for _, st := range plan.Statements {
		if isEnsure(st) {
			ensured[st.OnlyIfMissing.Name] = true
			continue
		}
		if st.Hoist && ensured[st.OnlyIfExists.Name] {
			continue // the enum labels of an ensured type
		}
		out = append(out, st.SQL)
	}
	return out
}

func trigDef(name, when, table string) string {
	return "CREATE TRIGGER " + name + " " + when + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION f()"
}

func pages(plan Plan) []string {
	var out []string
	for _, n := range plan.Notices {
		if n.Page {
			out = append(out, n.Message)
		}
	}
	return out
}

func infos(plan Plan) []string {
	var out []string
	for _, n := range plan.Notices {
		if !n.Page {
			out = append(out, n.Message)
		}
	}
	return out
}

const t1OID OID = 100

var t1Targets = map[OID]Target{t1OID: {
	Destination:     common.QualifiedTable{Namespace: "dst", Table: "T1"},
	ExcludedColumns: map[string]struct{}{"secret": {}},
	ReservedColumns: map[string]struct{}{"_peerdb_synced_at": {}},
}}

func col(attnum int16, name, typ string) Column {
	return Column{Attnum: attnum, Name: name, Type: typ, IsLocal: true}
}

func table(cols ...Column) *TableState {
	return &TableState{
		OID: t1OID, Schema: "app", Name: "t1", QName: "app.t1", Relkind: "r", Owner: "alice",
		ReplicaIdentity: "d", Columns: cols,
	}
}

// planDiff plans an ALTER TABLE message turning pre into post.
func planDiff(t *testing.T, pre, post *TableState) Plan {
	t.Helper()
	plan, err := PlanMessage(&Message{
		Event: "ddl_command_end", Tag: "ALTER TABLE", Query: "ALTER TABLE app.t1 ...",
		Tables: []TableChange{{OID: t1OID, Pre: pre, Post: post}},
	}, t1Targets)
	require.NoError(t, err)
	return plan
}

func TestPlanCaptureError(t *testing.T) {
	plan, err := PlanMessage(&Message{Tag: "ALTER TABLE", Error: "boom", SQLState: "XX000", Query: "ALTER TABLE x"}, t1Targets)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
	require.Len(t, plan.Notices, 1)
	require.True(t, plan.Notices[0].Page)
	for _, s := range []string{"ALTER TABLE", "XX000", "boom", "ALTER TABLE x"} {
		require.Contains(t, plan.Notices[0].Message, s)
	}
	_, err = PlanMessage(nil, t1Targets)
	require.Error(t, err)
}

func TestPlanColumns(t *testing.T) {
	withCol := func(c Column, f func(*Column)) Column {
		f(&c)
		return c
	}
	id := col(1, "id", "bigint")
	for _, tc := range []struct {
		name  string
		pre   []Column
		post  []Column
		want  []string
		pages int
	}{
		{
			name: "rename by attnum",
			pre:  []Column{id, col(2, "a", "text")},
			post: []Column{id, col(2, "MixedCase Col", "text")},
			want: []string{`ALTER TABLE "dst"."T1" RENAME COLUMN "a" TO "MixedCase Col"`},
		},
		{
			name: "swap names",
			pre:  []Column{col(1, "a", "int"), col(2, "b", "int")},
			post: []Column{col(1, "b", "int"), col(2, "a", "int")},
			want: []string{
				`ALTER TABLE "dst"."T1" RENAME COLUMN "a" TO "_peerdb_ddl_rename_0"`,
				`ALTER TABLE "dst"."T1" RENAME COLUMN "b" TO "_peerdb_ddl_rename_1"`,
				`ALTER TABLE "dst"."T1" RENAME COLUMN "_peerdb_ddl_rename_0" TO "b"`,
				`ALTER TABLE "dst"."T1" RENAME COLUMN "_peerdb_ddl_rename_1" TO "a"`,
			},
		},
		{
			name: "drop and re-add the same name",
			pre:  []Column{id, col(2, "x", "int")},
			post: []Column{id, col(3, "x", "text")},
			want: []string{`ALTER TABLE "dst"."T1" DROP COLUMN IF EXISTS "x"`, `ALTER TABLE "dst"."T1" ADD COLUMN "x" text`},
		},
		{
			name: "type with collation, default recast",
			pre:  []Column{id, withCol(col(2, "n", "text"), func(c *Column) { c.Default = ptr("'x'::text") })},
			post: []Column{id, withCol(col(2, "n", "character varying(20)"), func(c *Column) {
				c.Default, c.Collation = ptr("'x'::character varying"), ptr(`pg_catalog."C"`)
			})},
			want: []string{
				`ALTER TABLE "dst"."T1" ALTER COLUMN "n" DROP DEFAULT`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "n" TYPE character varying(20) COLLATE pg_catalog."C" USING "n"::character varying(20)`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "n" SET DEFAULT 'x'::character varying`,
			},
		},
		{
			name: "default and not null",
			pre:  []Column{id, withCol(col(2, "a", "int"), func(c *Column) { c.Default = ptr("0") }), col(3, "b", "int")},
			post: []Column{
				id, withCol(col(2, "a", "int"), func(c *Column) { c.NotNull = true }),
				withCol(col(3, "b", "int"), func(c *Column) { c.Default = ptr("1") }),
			},
			want: []string{
				`ALTER TABLE "dst"."T1" ALTER COLUMN "a" DROP DEFAULT`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "a" SET NOT NULL`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "b" SET DEFAULT 1`,
			},
		},
		{
			name: "identity add, set, drop",
			pre: []Column{
				col(1, "a", "int"), withCol(col(2, "b", "int"), func(c *Column) { c.Identity, c.NotNull = ptr("d"), true }),
				withCol(col(3, "c", "int"), func(c *Column) { c.Identity, c.NotNull = ptr("a"), true }),
			},
			post: []Column{
				withCol(col(1, "a", "int"), func(c *Column) { c.Identity, c.NotNull = ptr("a"), true }),
				withCol(col(2, "b", "int"), func(c *Column) { c.Identity, c.NotNull = ptr("a"), true }),
				withCol(col(3, "c", "int"), func(c *Column) { c.NotNull = false }),
			},
			want: []string{
				`ALTER TABLE "dst"."T1" ALTER COLUMN "a" SET NOT NULL`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "a" ADD GENERATED ALWAYS AS IDENTITY`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "b" SET GENERATED ALWAYS`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "c" DROP IDENTITY IF EXISTS`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "c" DROP NOT NULL`,
			},
		},
		{
			name: "generated expression, storage, compression, statistics",
			pre: []Column{
				col(1, "a", "int"),
				withCol(col(2, "g", "int"), func(c *Column) { c.Generated, c.GeneratedKind = ptr("(a * 2)"), ptr("s") }),
				withCol(col(3, "h", "int"), func(c *Column) { c.Generated, c.GeneratedKind = ptr("(a * 3)"), ptr("s") }),
				withCol(col(4, "t", "text"), func(c *Column) { c.Storage, c.Statistics = ptr("e"), ptr(100) }),
			},
			post: []Column{
				col(1, "a", "int"),
				withCol(col(2, "g", "int"), func(c *Column) { c.Generated, c.GeneratedKind = ptr("(a * 4)"), ptr("s") }),
				col(3, "h", "int"),
				withCol(col(4, "t", "text"), func(c *Column) { c.Compression = ptr("l") }),
			},
			want: []string{
				`ALTER TABLE "dst"."T1" ALTER COLUMN "g" SET EXPRESSION AS ((a * 4))`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "h" DROP EXPRESSION IF EXISTS`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "t" SET STORAGE DEFAULT`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "t" SET COMPRESSION lz4`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "t" SET STATISTICS -1`,
			},
		},
		{
			name: "type change resets storage",
			pre:  []Column{withCol(col(1, "t", "text"), func(c *Column) { c.Storage = ptr("e") })},
			post: []Column{col(1, "t", "character varying(5)")},
			want: []string{`ALTER TABLE "dst"."T1" ALTER COLUMN "t" TYPE character varying(5) USING "t"::character varying(5)`},
		},
		{
			name: "added columns",
			pre:  []Column{id},
			post: []Column{
				id,
				withCol(col(2, "d", "text"), func(c *Column) {
					c.Default, c.NotNull, c.Collation = ptr("'x'::text"), true, ptr(`pg_catalog."C"`)
				}),
				withCol(col(3, "g", "int"), func(c *Column) { c.Generated, c.GeneratedKind = ptr("(id * 2)"), ptr("s") }),
				withCol(col(4, "v", "int"), func(c *Column) { c.Generated, c.GeneratedKind = ptr("(id * 3)"), ptr("v") }),
				withCol(col(5, "i", "int"), func(c *Column) { c.Identity, c.NotNull = ptr("d"), true }),
				withCol(col(6, "s", "text"), func(c *Column) { c.Storage, c.Statistics = ptr("m"), ptr(10) }),
			},
			want: []string{
				`ALTER TABLE "dst"."T1" ADD COLUMN "d" text COLLATE pg_catalog."C" DEFAULT 'x'::text NOT NULL`,
				`ALTER TABLE "dst"."T1" ADD COLUMN "g" int GENERATED ALWAYS AS ((id * 2)) STORED`,
				`ALTER TABLE "dst"."T1" ADD COLUMN "v" int GENERATED ALWAYS AS ((id * 3)) VIRTUAL`,
				`ALTER TABLE "dst"."T1" ADD COLUMN "i" int GENERATED BY DEFAULT AS IDENTITY NOT NULL`,
				`ALTER TABLE "dst"."T1" ADD COLUMN "s" text`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "s" SET STORAGE MAIN`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "s" SET STATISTICS 10`,
			},
		},
		{
			name: "dropped column, no cascade",
			pre:  []Column{id, col(2, "gone", "int")},
			post: []Column{id},
			want: []string{`ALTER TABLE "dst"."T1" DROP COLUMN IF EXISTS "gone"`},
		},
		{
			name: "excluded and reserved columns",
			pre:  []Column{id, col(2, "secret", "int"), col(3, "a", "int"), col(4, "b", "int")},
			post: []Column{
				id, col(2, "secret", "bigint"), col(3, "secret", "int"), col(4, "_peerdb_synced_at", "int"),
				col(5, "secret", "int"),
			},
			pages: 2,
		},
		{
			name:  "excluded renamed to included",
			pre:   []Column{id, col(2, "secret", "int")},
			post:  []Column{id, col(2, "public", "int")},
			pages: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := planDiff(t, table(tc.pre...), table(tc.post...))
			require.Equal(t, tc.want, diffSQLs(plan))
			require.Len(t, pages(plan), tc.pages)
		})
	}
}

func TestPlanConstraints(t *testing.T) {
	c := func(oid OID, name, typ, def string, validated bool) Constraint {
		return Constraint{OID: oid, Name: name, Type: typ, Def: def, Validated: validated, IsLocal: true}
	}
	pre := table(col(1, "a", "int"))
	pre.Constraints = []Constraint{
		c(1, "renamed", "c", "CHECK ((a > 0))", true),
		c(2, "changed", "c", "CHECK ((a > 1))", true),
		c(3, "validated", "f", "FOREIGN KEY (a) REFERENCES app.t0(id) NOT VALID", false),
		c(4, "dropped", "c", "CHECK ((a > 3))", true),
		c(5, "rebuilt", "u", "UNIQUE (a)", true),
		{OID: 6, Name: "inherited", Type: "c", Def: "CHECK (true)", IsLocal: false, InheritedFrom: ptr(OID(60))},
	}
	post := table(col(1, "a", "int"))
	post.Constraints = []Constraint{
		c(1, "renamed2", "c", "CHECK ((a > 0))", true),
		c(22, "changed", "c", "CHECK ((a > 2))", true),
		c(3, "validated", "f", "FOREIGN KEY (a) REFERENCES app.t0(id)", true),
		c(55, "rebuilt", "u", "UNIQUE (a)", true),
		c(7, "added_fk", "f", "FOREIGN KEY (a) REFERENCES app.t0(id)", true),
		c(8, "added_pk", "p", "PRIMARY KEY (a)", true),
	}
	require.Equal(t, []string{
		`ALTER TABLE "dst"."T1" RENAME CONSTRAINT "renamed" TO "renamed2"`,
		`ALTER TABLE "dst"."T1" DROP CONSTRAINT IF EXISTS "changed"`,
		`ALTER TABLE "dst"."T1" DROP CONSTRAINT IF EXISTS "dropped"`,
		`ALTER TABLE "dst"."T1" VALIDATE CONSTRAINT "validated"`,
		`ALTER TABLE "dst"."T1" ADD CONSTRAINT "added_pk" PRIMARY KEY (a)`,
		`ALTER TABLE "dst"."T1" ADD CONSTRAINT "changed" CHECK ((a > 2))`,
		`ALTER TABLE "dst"."T1" ADD CONSTRAINT "added_fk" FOREIGN KEY (a) REFERENCES app.t0(id)`,
	}, sqls(planDiff(t, pre, post)))
}

func TestPlanIndexes(t *testing.T) {
	ix := func(oid OID, name, using string) Index {
		return Index{OID: oid, Name: name, Using: ptr(using), Valid: true}
	}
	pre := table(col(1, "a", "int"))
	pre.Indexes = []Index{
		ix(1, "old_name", "btree (a)"),
		ix(2, "changed", "btree (a)"),
		ix(3, "dropped", "hash (a)"),
		ix(4, "reindexed", "btree (a)"),
		{OID: 5, Name: "t1_pkey", Using: ptr("btree (a)"), Valid: true, ConstraintOID: ptr(OID(50))},
		ix(10, "same_oid", "btree (a)"),
		ix(11, "same_oid_renamed", "btree (a)"),
	}
	post := table(col(1, "a", "int"))
	post.Indexes = []Index{
		ix(1, "new_name", "btree (a)"),
		ix(22, "changed", "btree (a) WHERE (a > 0)"),
		ix(44, "reindexed", "btree (a)"),
		// the same oid with another definition: Postgres changed it itself (a column was renamed)
		ix(10, "same_oid", "btree (a_renamed)"),
		ix(11, "same_oid_renamed2", "btree (a_renamed)"),
		{OID: 6, Name: "uniq", Using: ptr("btree (lower(a::text))"), Valid: true, Unique: true},
		{OID: 7, Name: "invalid", Using: ptr("btree (a)"), Valid: false},
		{OID: 8, Name: "child", Using: ptr("btree (a)"), Valid: true, ParentIndexOID: ptr(OID(80))},
		{OID: 9, Name: "no_using", Def: "CREATE INDEX no_using ON weird", Valid: true},
	}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`ALTER INDEX "dst"."old_name" RENAME TO "new_name"`,
		`ALTER INDEX "dst"."same_oid_renamed" RENAME TO "same_oid_renamed2"`,
		`DROP INDEX IF EXISTS "dst"."changed"`,
		`DROP INDEX IF EXISTS "dst"."dropped"`,
		`CREATE INDEX IF NOT EXISTS "changed" ON "dst"."T1" USING btree (a) WHERE (a > 0)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS "uniq" ON "dst"."T1" USING btree (lower(a::text))`,
	}, sqls(plan))
	require.Len(t, pages(plan), 1)
}

func TestPlanRewrites(t *testing.T) {
	pre := table(col(1, "id", "bigint"), col(2, "b", "int"))
	added := func(f func(*Column)) *TableState {
		c := col(3, "c", "timestamp with time zone")
		f(&c)
		return table(col(1, "id", "bigint"), col(2, "b", "int"), c)
	}
	plain := table(col(1, "id", "bigint"), col(2, "b", "int"), col(3, "x", "int"))
	retyped := table(col(1, "id", "bigint"), col(2, "b", "bigint"))
	for _, tc := range []struct {
		post   *TableState
		name   string
		query  string
		want   []string // statements, when checked
		reason *int     // nil: no rewrite
		page   bool
	}{
		{
			name: "volatile default, per-row values", reason: ptr(RewriteDefaultValue), page: true,
			post: added(func(c *Column) { c.Default = ptr("clock_timestamp()") }),
			want: []string{`ALTER TABLE "dst"."T1" ADD COLUMN "c" timestamp with time zone DEFAULT clock_timestamp()`},
		},
		{
			name: "nextval default", reason: ptr(RewriteDefaultValue), page: true,
			post: added(func(c *Column) { c.Type, c.Default = "bigint", ptr("nextval('app.s'::regclass)") }),
		},
		{
			// now() is stable: the source stored one value for every existing row
			name: "stable default with a fast default", reason: nil,
			post: added(func(c *Column) {
				c.Default, c.MissingValue, c.NotNull = ptr("now()"), ptr("2026-11-29 01:02:03.456+00"), true
			}),
			want: []string{
				`ALTER TABLE "dst"."T1" ADD COLUMN "c" timestamp with time zone ` +
					`DEFAULT '2026-11-29 01:02:03.456+00'::timestamp with time zone NOT NULL`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "c" SET DEFAULT now()`,
			},
		},
		{
			// a rewrite for another reason in the same statement does not lose the fast default
			name: "fast default in a rewritten table", reason: ptr(RewriteDefaultValue),
			post: added(func(c *Column) { c.Default, c.MissingValue = ptr("now()"), ptr("it's") }),
			want: []string{
				`ALTER TABLE "dst"."T1" ADD COLUMN "c" timestamp with time zone DEFAULT 'it''s'::timestamp with time zone`,
				`ALTER TABLE "dst"."T1" ALTER COLUMN "c" SET DEFAULT now()`,
			},
		},
		{
			name: "immutable default keeps its expression", reason: nil,
			post: added(func(c *Column) {
				c.Type, c.Default, c.DefaultImmutable, c.MissingValue = "integer", ptr("(1 + 2)"), true, ptr("3")
			}),
			want: []string{`ALTER TABLE "dst"."T1" ADD COLUMN "c" integer DEFAULT (1 + 2)`},
		},
		{
			// a constant default on a domain type forces a rewrite on the source
			name: "constant default on a domain", reason: ptr(RewriteDefaultValue),
			post: added(func(c *Column) { c.Type, c.Default, c.DefaultImmutable = "app.posint", ptr("5"), true }),
			want: []string{`ALTER TABLE "dst"."T1" ADD COLUMN "c" app.posint DEFAULT 5`},
		},
		{
			name: "stored generated column", reason: ptr(RewriteDefaultValue),
			post: added(func(c *Column) { c.Type, c.Generated, c.GeneratedKind = "bigint", ptr("(id * 2)"), ptr("s") }),
			want: []string{`ALTER TABLE "dst"."T1" ADD COLUMN "c" bigint GENERATED ALWAYS AS ((id * 2)) STORED`},
		},
		{
			name: "identity column on existing rows", reason: ptr(RewriteDefaultValue), page: true,
			post: added(func(c *Column) { c.Type, c.Identity, c.NotNull = "bigint", ptr("a"), true }),
		},
		{name: "rewrite without values", post: plain, reason: ptr(RewriteDefaultValue)},
		{
			name: "using", post: retyped, reason: ptr(RewriteColumnRewrite), page: true,
			query: "alter table t alter b type bigint using b + 1",
		},
		{name: "type change without using", post: retyped, reason: ptr(RewriteColumnRewrite), query: "alter table t alter b type bigint"},
		{name: "set logged", post: pre, reason: ptr(RewriteAlterPersistence), query: "USING"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := PlanMessage(&Message{Tag: "ALTER TABLE", Query: tc.query, Tables: []TableChange{
				{OID: t1OID, Pre: pre, Post: tc.post, Rewritten: tc.reason},
			}}, t1Targets)
			require.NoError(t, err)
			if tc.page {
				require.Equal(t, []string{rewriteNotice}, pages(plan))
				require.NotEmpty(t, plan.Statements)
			} else {
				require.Empty(t, pages(plan))
			}
			if tc.want != nil {
				require.Equal(t, tc.want, sqls(plan))
			}
			for _, st := range plan.Statements {
				requireIdempotentForm(t, st)
			}
		})
	}
}

// TestPlanSameOIDDefinitionChanges checks that objects which keep their oid while their
// definition text changes are left alone: Postgres changed them itself, because a table or
// column they reference was renamed, and the destination's own rename changes them too.
func TestPlanSameOIDDefinitionChanges(t *testing.T) {
	pre := table(col(1, "id", "bigint"), col(2, "a", "int"))
	pre.Constraints = []Constraint{
		{OID: 1, Name: "c", Type: "c", Def: "CHECK ((a > 0))", Validated: true, IsLocal: true},
		{OID: 2, Name: "fk", Type: "f", Def: "FOREIGN KEY (a) REFERENCES app.t0(id)", Validated: true, IsLocal: true},
	}
	pre.Indexes = []Index{{OID: 3, Name: "i", Using: ptr("btree (a)"), Valid: true}}
	pre.Triggers = []Trigger{{OID: 4, Name: "tg", Def: trigDef("tg", "BEFORE UPDATE OF a", "app.t1"), Enabled: "O"}}

	// app.t0 was renamed to app.t0_renamed: only the FK's text changes
	post := table(col(1, "id", "bigint"), col(2, "a", "int"))
	post.Constraints = []Constraint{pre.Constraints[0], pre.Constraints[1]}
	post.Constraints[1].Def = "FOREIGN KEY (a) REFERENCES app.t0_renamed(id)"
	post.Indexes = pre.Indexes
	post.Triggers = pre.Triggers
	plan := planDiff(t, pre, post)
	require.Empty(t, plan.Statements)
	require.Empty(t, plan.Notices)

	// a column rename changes the text of everything that names it
	renamed := table(col(1, "id", "bigint"), col(2, "b", "int"))
	renamed.Constraints = []Constraint{
		{OID: 1, Name: "c", Type: "c", Def: "CHECK ((b > 0))", Validated: true, IsLocal: true},
		{OID: 2, Name: "fk", Type: "f", Def: "FOREIGN KEY (b) REFERENCES app.t0(id)", Validated: true, IsLocal: true},
	}
	renamed.Indexes = []Index{{OID: 3, Name: "i", Using: ptr("btree (b)"), Valid: true}}
	renamed.Triggers = []Trigger{{OID: 4, Name: "tg", Def: trigDef("tg", "BEFORE UPDATE OF b", "app.t1"), Enabled: "O"}}
	plan = planDiff(t, pre, renamed)
	require.Equal(t, []string{`ALTER TABLE "dst"."T1" RENAME COLUMN "a" TO "b"`}, sqls(plan))
	require.Empty(t, plan.Notices)
}

// TestPlanFKRenameRoundTrip: renaming a table with a self-referencing foreign key away and back
// must not re-add the foreign key as REFERENCES t2_renamed(id), which would fail on the
// destination, whose table keeps its name.
func TestPlanFKRenameRoundTrip(t *testing.T) {
	const t2OID OID = 200
	targets := map[OID]Target{t2OID: {Destination: common.QualifiedTable{Namespace: "app", Table: "t2"}}}
	state := func(name string) *TableState {
		qname := "app." + name
		return &TableState{
			OID: t2OID, Schema: "app", Name: name, QName: qname, Relkind: "r", Owner: "alice", ReplicaIdentity: "d",
			Columns: []Column{col(1, "id", "bigint"), col(2, "parent", "bigint")},
			Constraints: []Constraint{
				{OID: 1, Name: "t2_pkey", Type: "p", Def: "PRIMARY KEY (id)", Validated: true, IsLocal: true, IndexOID: ptr(OID(2))},
				{
					OID: 3, Name: "t2_parent_fkey", Type: "f", Validated: true, IsLocal: true,
					Def: "FOREIGN KEY (parent) REFERENCES " + qname + "(id)",
				},
			},
			Indexes: []Index{{
				OID: 2, Name: "t2_pkey", Using: ptr("btree (id)"), Valid: true, Unique: true, Primary: true,
				ConstraintOID: ptr(OID(1)), KeyColumns: []string{"id"},
			}},
			Triggers: []Trigger{{OID: 4, Name: "tg", Def: trigDef("tg", "AFTER INSERT", qname), Enabled: "O"}},
		}
	}
	original, renamed := state("t2"), state("t2_renamed")
	for _, step := range []struct{ pre, post *TableState }{{original, renamed}, {renamed, original}} {
		plan, err := PlanMessage(&Message{
			Event: "ddl_command_end", Tag: "ALTER TABLE",
			Query:  "ALTER TABLE " + step.pre.QName + " RENAME TO " + step.post.Name,
			Tables: []TableChange{{OID: t2OID, Pre: step.pre, Post: step.post}},
		}, targets)
		require.NoError(t, err)
		require.Empty(t, plan.Statements, "%s -> %s", step.pre.QName, step.post.QName)
		require.Empty(t, pages(plan))
		require.Len(t, infos(plan), 1)
	}
}

// TestPlanMirroredTableRename checks that the rename or SET SCHEMA of a mirrored table is not
// applied: the mirror maps tables by name.
func TestPlanMirroredTableRename(t *testing.T) {
	pre := table(col(1, "id", "bigint"))
	renamed := table(col(1, "id", "bigint"))
	renamed.Name, renamed.QName = "t1_new", "app.t1_new"
	moved := table(col(1, "id", "bigint"))
	moved.Schema, moved.QName = "other", "other.t1"
	for _, post := range []*TableState{renamed, moved} {
		plan := planDiff(t, pre, post)
		require.Empty(t, plan.Statements)
		require.Empty(t, pages(plan))
		require.Equal(t, []string{
			"app.t1 was renamed or moved to " + post.QName + ` on the source; the destination table "dst"."T1" keeps its name`,
		}, infos(plan))
	}
}

// requireIdempotentForm checks that a table, index, trigger, policy or type statement is
// guarded, or uses IF [NOT] EXISTS, so that it is skipped when its change is already there.
func requireIdempotentForm(t *testing.T, st Statement) {
	t.Helper()
	sql := st.SQL
	hasExists := func(kind ObjectKind) bool { return st.OnlyIfExists != nil && st.OnlyIfExists.Kind == kind }
	hasMissing := func(kind ObjectKind) bool { return st.OnlyIfMissing != nil && st.OnlyIfMissing.Kind == kind }
	switch {
	case strings.Contains(sql, " ATTACH PARTITION ") || strings.HasSuffix(strings.Fields(sql)[len(strings.Fields(sql))-2], "INHERIT") &&
		!strings.Contains(sql, " NO INHERIT "):
		require.True(t, hasMissing(KindPartition), sql)
	case strings.Contains(sql, " DETACH PARTITION ") || strings.Contains(sql, " NO INHERIT "):
		require.True(t, hasExists(KindPartition), sql)
	case strings.HasPrefix(sql, "CREATE TABLE "):
		require.Contains(t, sql, "CREATE TABLE IF NOT EXISTS ")
	case strings.HasPrefix(sql, "ALTER TABLE ") && (strings.Contains(sql, " SET SCHEMA ") || strings.Contains(sql, " RENAME TO ")):
		require.True(t, hasExists(KindRelation) && hasMissing(KindRelation), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " RENAME COLUMN "):
		require.True(t, hasExists(KindColumn) && hasMissing(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " ADD COLUMN "):
		require.True(t, hasMissing(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " DROP COLUMN "):
		require.Contains(t, sql, " DROP COLUMN IF EXISTS ")
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " ALTER COLUMN "):
		require.True(t, hasExists(KindColumn), sql)
	case strings.HasPrefix(sql, "COMMENT ON COLUMN "):
		require.True(t, hasExists(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " ADD CONSTRAINT "):
		require.True(t, hasMissing(KindConstraint), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " RENAME CONSTRAINT "):
		require.True(t, hasExists(KindConstraint) && hasMissing(KindConstraint), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") &&
		(strings.Contains(sql, " VALIDATE CONSTRAINT ") || strings.Contains(sql, " ALTER CONSTRAINT ")):
		require.True(t, hasExists(KindConstraint), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.Contains(sql, " DROP CONSTRAINT "):
		require.Contains(t, sql, " DROP CONSTRAINT IF EXISTS ")
	case strings.HasPrefix(sql, "COMMENT ON CONSTRAINT "):
		require.True(t, hasExists(KindConstraint), sql)
	case strings.HasPrefix(sql, "CREATE INDEX ") || strings.HasPrefix(sql, "CREATE UNIQUE INDEX "):
		require.Contains(t, sql, " INDEX IF NOT EXISTS ")
	case strings.HasPrefix(sql, "ALTER INDEX ") && strings.Contains(sql, " RENAME TO "):
		require.True(t, hasExists(KindIndex) && hasMissing(KindIndex), sql)
	case strings.HasPrefix(sql, "COMMENT ON INDEX "):
		require.True(t, hasExists(KindIndex), sql)
	case strings.HasPrefix(sql, "CREATE TRIGGER ") || strings.HasPrefix(sql, "CREATE CONSTRAINT TRIGGER "):
		require.True(t, hasMissing(KindTrigger), sql)
	case strings.HasPrefix(sql, "ALTER TRIGGER "):
		require.True(t, hasExists(KindTrigger) && hasMissing(KindTrigger), sql)
	case strings.HasPrefix(sql, "ALTER TABLE ") && strings.HasSuffix(strings.Fields(sql)[len(strings.Fields(sql))-2], "TRIGGER"):
		require.True(t, hasExists(KindTrigger), sql)
	case strings.HasPrefix(sql, "CREATE POLICY "):
		require.True(t, hasMissing(KindPolicy), sql)
	case strings.HasPrefix(sql, "ALTER POLICY "):
		require.True(t, hasExists(KindPolicy) && hasMissing(KindPolicy), sql)
	case strings.HasPrefix(sql, "DROP "):
		require.Contains(t, sql, " IF EXISTS ")
	case strings.HasPrefix(sql, "ALTER TYPE ") && strings.Contains(sql, " RENAME VALUE "):
		require.True(t, hasExists(KindEnumLabel) && hasMissing(KindEnumLabel), sql)
	case strings.HasPrefix(sql, "ALTER TYPE ") && strings.Contains(sql, " ADD VALUE "):
		require.Contains(t, sql, " ADD VALUE IF NOT EXISTS ")
	case strings.HasPrefix(sql, "ALTER TYPE ") && strings.Contains(sql, " RENAME ATTRIBUTE "):
		require.True(t, hasExists(KindColumn) && hasMissing(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER TYPE ") && strings.Contains(sql, " ADD ATTRIBUTE "):
		require.True(t, hasExists(KindType) && hasMissing(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER TYPE ") && strings.Contains(sql, " ALTER ATTRIBUTE "):
		require.True(t, hasExists(KindColumn), sql)
	case strings.HasPrefix(sql, "ALTER DOMAIN ") && strings.Contains(sql, " ADD CONSTRAINT "):
		require.True(t, hasExists(KindType) && hasMissing(KindDomainConstraint), sql)
	case strings.HasPrefix(sql, "ALTER DOMAIN ") && strings.Contains(sql, " VALIDATE CONSTRAINT "):
		require.True(t, hasExists(KindDomainConstraint), sql)
	}
}

// partitioned is the mirrored t1 as a partitioned table with the given children.
func partitioned(children ...ChildRef) *TableState {
	s := table(col(1, "id", "bigint"), col(2, "b", "int"))
	s.Relkind, s.PartitionKey, s.Children = "p", ptr("RANGE (id)"), children
	return s
}

// partition is a partition of t1, whose columns it inherits.
func partition(oid OID, name string, bound string) *TableState {
	inherited := func(c Column) Column {
		c.IsLocal, c.Inherited = false, true
		return c
	}
	return &TableState{
		OID: oid, Schema: "App", Name: name, QName: `"App".` + qi(name), Relkind: "r", Owner: "alice",
		ReplicaIdentity: "d", PartitionBound: ptr(bound),
		Parents: []RelRef{{OID: t1OID, Schema: "app", Name: "t1", QName: "app.t1"}},
		Columns: []Column{inherited(col(1, "id", "bigint")), inherited(col(2, "b", "int"))},
	}
}

func TestPlanPartitionMembership(t *testing.T) {
	const p1OID, p2OID OID = 201, 202
	p1 := ChildRef{OID: p1OID, Schema: "App", Name: "P1", Bound: ptr("FOR VALUES FROM (0) TO (10)")}
	p2 := ChildRef{OID: p2OID, Schema: "App", Name: "P2", Bound: ptr("FOR VALUES FROM (10) TO (20)")}
	member := func(child string) *ObjectRef {
		return &ObjectRef{Kind: KindPartition, Parent: `"dst"."T1"`, Name: child}
	}
	plan := func(msg *Message) Plan {
		t.Helper()
		plan, err := PlanMessage(msg, t1Targets)
		require.NoError(t, err)
		for _, st := range plan.Statements {
			requireIdempotentForm(t, st)
		}
		return plan
	}

	t.Run("attach", func(t *testing.T) {
		got := plan(&Message{Tag: "ALTER TABLE", Tables: []TableChange{
			{OID: t1OID, Pre: partitioned(p1), Post: partitioned(p1, p2)},
		}})
		require.Equal(t, []Statement{
			{SQL: `CREATE TABLE IF NOT EXISTS "App"."P2" PARTITION OF "dst"."T1" FOR VALUES FROM (10) TO (20)`},
			{
				SQL:           `ALTER TABLE "dst"."T1" ATTACH PARTITION "App"."P2" FOR VALUES FROM (10) TO (20)`,
				OnlyIfMissing: member(`"App"."P2"`),
			},
		}, got.Statements)
		require.Equal(t, []string{
			`"App"."P2" joined app.t1 with the rows it already had, which were not replicated; resync app.t1`,
		}, pages(got))
	})

	t.Run("create partition of, before the partition's own diff", func(t *testing.T) {
		post := partition(p2OID, "P2", "FOR VALUES FROM (10) TO (20)")
		post.PartitionKey = ptr("LIST (b)")
		post.Constraints = []Constraint{{OID: 9, Name: "P2_b", Type: "c", Def: "CHECK ((b > 0))", Validated: true, IsLocal: true}}
		got := plan(&Message{
			Tag:      "CREATE TABLE",
			Commands: []Command{{ObjID: ptr(p2OID), CommandTag: "CREATE TABLE", ObjectType: "table"}},
			// the partition comes first, as messages list tables by oid
			Tables: []TableChange{
				{OID: p2OID, Post: post},
				{OID: t1OID, Pre: partitioned(p1), Post: partitioned(p1, p2)},
			},
		})
		require.Equal(t, []string{
			`CREATE TABLE IF NOT EXISTS "App"."P2" PARTITION OF "dst"."T1" FOR VALUES FROM (10) TO (20) PARTITION BY LIST (b)`,
			`ALTER TABLE "dst"."T1" ATTACH PARTITION "App"."P2" FOR VALUES FROM (10) TO (20)`,
			`ALTER TABLE "App"."P2" ADD CONSTRAINT "P2_b" CHECK ((b > 0))`,
			// the destination's new partition is owned by the user that created it
			`ALTER TABLE "App"."P2" OWNER TO "alice"`,
		}, sqls(got))
		require.Empty(t, got.Notices)
	})

	t.Run("detach", func(t *testing.T) {
		got := plan(&Message{Tag: "ALTER TABLE", Tables: []TableChange{
			{OID: t1OID, Pre: partitioned(p1, p2), Post: partitioned(p2)},
		}})
		require.Equal(t, []Statement{{
			SQL:          `ALTER TABLE "dst"."T1" DETACH PARTITION "App"."P1"`,
			OnlyIfExists: member(`"App"."P1"`),
		}}, got.Statements)
		require.Empty(t, got.Notices)
	})

	t.Run("drop partition", func(t *testing.T) {
		got := plan(&Message{
			Event: "sql_drop", Tag: "DROP TABLE",
			Dropped: []DroppedObject{{ObjID: p1OID, ObjectType: "table", Identity: `"App"."P1"`, Original: true}},
			Tables: []TableChange{
				{OID: p1OID, Pre: partition(p1OID, "P1", *p1.Bound)},
				{OID: t1OID, Pre: partitioned(p1, p2), Post: partitioned(p2)},
			},
		})
		require.Equal(t, []Statement{{
			SQL:          `DROP TABLE IF EXISTS "App"."P1"`,
			OnlyIfExists: member(`"App"."P1"`),
		}}, got.Statements)
		require.Empty(t, got.Notices)
	})

	t.Run("dropping the parent drops nothing else", func(t *testing.T) {
		got := plan(&Message{
			Event: "sql_drop", Tag: "DROP TABLE",
			Tables: []TableChange{
				{OID: t1OID, Pre: partitioned(p1)},
				{OID: p1OID, Pre: partition(p1OID, "P1", *p1.Bound)},
			},
		})
		require.Empty(t, got.Statements)
		require.Equal(t, []string{`mirrored table dropped on source; destination table "dst"."T1" left in place`}, pages(got))
	})

	t.Run("inheritance", func(t *testing.T) {
		parent := func(children ...ChildRef) *TableState {
			s := table(col(1, "id", "bigint"))
			s.Children = children
			return s
		}
		kid := ChildRef{OID: p1OID, Schema: "App", Name: "Kid"}
		got := plan(&Message{Tag: "ALTER TABLE", Tables: []TableChange{{OID: t1OID, Pre: parent(), Post: parent(kid)}}})
		require.Equal(t, []string{
			`CREATE TABLE IF NOT EXISTS "App"."Kid" () INHERITS ("dst"."T1")`,
			`ALTER TABLE "App"."Kid" INHERIT "dst"."T1"`,
		}, sqls(got))
		require.Len(t, pages(got), 1)
		got = plan(&Message{Tag: "ALTER TABLE", Tables: []TableChange{{OID: t1OID, Pre: parent(kid), Post: parent()}}})
		require.Equal(t, []Statement{{
			SQL:          `ALTER TABLE "App"."Kid" NO INHERIT "dst"."T1"`,
			OnlyIfExists: member(`"App"."Kid"`),
		}}, got.Statements)
	})
}

func TestPlanDescendants(t *testing.T) {
	const p1OID, p1aOID OID = 201, 211
	plan := func(tables ...TableChange) Plan {
		t.Helper()
		plan, err := PlanMessage(&Message{Tag: "ALTER TABLE", Tables: tables}, t1Targets)
		require.NoError(t, err)
		for _, st := range plan.Statements {
			requireIdempotentForm(t, st)
		}
		return plan
	}

	t.Run("inherited columns are left to the parent", func(t *testing.T) {
		pre := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		post := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		// stored before the parent's ADD COLUMN and ALTER TYPE, which recursed into it
		post.Columns[1].Type = "bigint"
		post.Columns[1].Statistics = ptr(100)
		post.Columns[1].NotNull = true
		post.Columns = append(post.Columns, Column{Attnum: 3, Name: "z", Type: "int", Inherited: true})
		// a table attached as a partition declares the columns it inherits
		post.Columns[0].IsLocal = true
		post.Indexes = []Index{{OID: 7, Name: "P1_b", Def: "CREATE INDEX ...", Using: ptr("btree (b)"), Valid: true}}
		got := plan(TableChange{OID: p1OID, Pre: pre, Post: post})
		require.Equal(t, []string{
			`ALTER TABLE "App"."P1" ALTER COLUMN "b" SET NOT NULL`,
			`ALTER TABLE "App"."P1" ALTER COLUMN "b" SET STATISTICS 100`,
			`CREATE INDEX IF NOT EXISTS "P1_b" ON "App"."P1" USING btree (b)`,
		}, sqls(got))
		require.Empty(t, got.Notices)
	})

	t.Run("comments on inherited columns are the partition's own", func(t *testing.T) {
		pre := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		pre.Columns[1].Comment = ptr("old")
		post := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		post.Columns[0].Comment = ptr("child column")
		got := plan(TableChange{OID: p1OID, Pre: pre, Post: post})
		require.Equal(t, []string{
			`COMMENT ON COLUMN "App"."P1"."id" IS 'child column'`,
			`COMMENT ON COLUMN "App"."P1"."b" IS NULL`,
		}, sqls(got))
		require.Equal(t, subRef(KindColumn, `"App"."P1"`, "id"), got.Statements[0].OnlyIfExists)
		require.Empty(t, got.Notices)
	})

	t.Run("a grandchild, renamed, after its ancestors", func(t *testing.T) {
		mid := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		mid.Relkind = "p"
		leafPre := partition(p1aOID, "Leaf", "FOR VALUES FROM (0) TO (5)")
		leafPre.Parents = []RelRef{{OID: p1OID, Schema: "App", Name: "P1", QName: `"App"."P1"`}}
		leafPost := *leafPre
		leafPost.Schema, leafPost.QName = "Other", `"Other"."Leaf"`
		got := plan(
			TableChange{OID: p1aOID, Pre: leafPre, Post: &leafPost},
			TableChange{OID: p1OID, Pre: mid, Post: mid},
		)
		require.Equal(t, []Statement{{
			SQL:           `ALTER TABLE "App"."Leaf" SET SCHEMA "Other"`,
			OnlyIfExists:  &ObjectRef{Kind: KindRelation, Name: `"App"."Leaf"`},
			OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: `"Other"."Leaf"`},
		}}, got.Statements)
		require.Empty(t, got.Notices)
	})

	t.Run("a relation outside the mirror is ignored", func(t *testing.T) {
		other := partition(p1OID, "P1", "FOR VALUES FROM (0) TO (10)")
		other.Parents = []RelRef{{OID: 999, Schema: "app", Name: "unmirrored", QName: "app.unmirrored"}}
		post := *other
		post.Indexes = []Index{{OID: 7, Name: "i", Using: ptr("btree (b)"), Valid: true}}
		got := plan(TableChange{OID: p1OID, Pre: other, Post: &post})
		require.Empty(t, got.Statements)
		require.Empty(t, got.Notices)
	})

	t.Run("typed table columns come from the type", func(t *testing.T) {
		pre := table(col(1, "x", "int"))
		pre.OfType = ptr(OID(55))
		post := table(col(1, "x", "bigint"), col(2, "y", "int"))
		post.OfType = ptr(OID(55))
		post.Columns[0].Default = ptr("0")
		post.Columns[0].Comment = ptr("typed column")
		got := planDiff(t, pre, post)
		require.Equal(t, []string{
			`ALTER TABLE "dst"."T1" ALTER COLUMN "x" SET DEFAULT 0`,
			`COMMENT ON COLUMN "dst"."T1"."x" IS 'typed column'`,
		}, sqls(got))
		require.Empty(t, got.Notices)
	})
}
