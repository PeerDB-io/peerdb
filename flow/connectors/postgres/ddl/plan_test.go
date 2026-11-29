package ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func ptr[T any](v T) *T { return &v }

func sqls(plan Plan) []string {
	out := make([]string, 0, len(plan.Statements))
	for _, st := range plan.Statements {
		out = append(out, st.SQL)
	}
	return out
}

// diffSQLs drops the guarded "ensure" statements of step (b), leaving what the message changed.
func diffSQLs(plan Plan) []string {
	var out []string
	ensured := make(map[string]bool)
	for _, st := range plan.Statements {
		if st.OnlyIfMissing != nil {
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

var t1Resolver = mapResolver{t1OID: {
	DestinationTable: `dst."T1"`,
	ExcludedColumns:  map[string]struct{}{"secret": {}},
	ReservedColumns:  map[string]struct{}{"_peerdb_synced_at": {}},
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
	}, t1Resolver)
	require.NoError(t, err)
	return plan
}

func TestPlanCaptureError(t *testing.T) {
	plan, err := PlanMessage(&Message{Tag: "ALTER TABLE", Error: "boom", SQLState: "XX000", Query: "ALTER TABLE x"}, t1Resolver)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
	require.Len(t, plan.Notices, 1)
	require.True(t, plan.Notices[0].Page)
	for _, s := range []string{"ALTER TABLE", "XX000", "boom", "ALTER TABLE x"} {
		require.Contains(t, plan.Notices[0].Message, s)
	}
	_, err = PlanMessage(nil, t1Resolver)
	require.Error(t, err)
}

func TestPlanMirroredTableWithoutPreOrPost(t *testing.T) {
	post := table(col(1, "id", "bigint"), col(2, "m", "app.mood"))
	post.DependsOn.Types = []TypeState{{
		OID: 7, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e",
		EnumLabels: []EnumLabel{{OID: 1, Label: "a"}},
	}}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE TYPE app.mood AS ENUM ('a')",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'a'",
	}, sqls(plan))
	require.Len(t, infos(plan), 1)
	require.Empty(t, pages(plan))

	plan = planDiff(t, table(col(1, "id", "bigint")), nil)
	require.Empty(t, plan.Statements)
	require.Len(t, pages(plan), 1)
	require.Contains(t, pages(plan)[0], "mirrored table dropped on source; destination table")

	// relations the resolver does not know are ignored
	plan, err := PlanMessage(&Message{Tables: []TableChange{{OID: 999, Pre: table(), Post: table(col(1, "x", "int"))}}}, t1Resolver)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
	require.Empty(t, plan.Notices)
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
			want: []string{`ALTER TABLE dst."T1" RENAME COLUMN "a" TO "MixedCase Col"`},
		},
		{
			name: "swap names",
			pre:  []Column{col(1, "a", "int"), col(2, "b", "int")},
			post: []Column{col(1, "b", "int"), col(2, "a", "int")},
			want: []string{
				`ALTER TABLE dst."T1" RENAME COLUMN "a" TO "_peerdb_ddl_rename_0"`,
				`ALTER TABLE dst."T1" RENAME COLUMN "b" TO "_peerdb_ddl_rename_1"`,
				`ALTER TABLE dst."T1" RENAME COLUMN "_peerdb_ddl_rename_0" TO "b"`,
				`ALTER TABLE dst."T1" RENAME COLUMN "_peerdb_ddl_rename_1" TO "a"`,
			},
		},
		{
			name: "drop and re-add the same name",
			pre:  []Column{id, col(2, "x", "int")},
			post: []Column{id, col(3, "x", "text")},
			want: []string{`ALTER TABLE dst."T1" DROP COLUMN "x"`, `ALTER TABLE dst."T1" ADD COLUMN "x" text`},
		},
		{
			name: "type with collation, default recast",
			pre:  []Column{id, withCol(col(2, "n", "text"), func(c *Column) { c.Default = ptr("'x'::text") })},
			post: []Column{id, withCol(col(2, "n", "character varying(20)"), func(c *Column) {
				c.Default, c.Collation = ptr("'x'::character varying"), ptr(`pg_catalog."C"`)
			})},
			want: []string{
				`ALTER TABLE dst."T1" ALTER COLUMN "n" DROP DEFAULT`,
				`ALTER TABLE dst."T1" ALTER COLUMN "n" TYPE character varying(20) COLLATE pg_catalog."C" USING "n"::character varying(20)`,
				`ALTER TABLE dst."T1" ALTER COLUMN "n" SET DEFAULT 'x'::character varying`,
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
				`ALTER TABLE dst."T1" ALTER COLUMN "a" DROP DEFAULT`,
				`ALTER TABLE dst."T1" ALTER COLUMN "a" SET NOT NULL`,
				`ALTER TABLE dst."T1" ALTER COLUMN "b" SET DEFAULT 1`,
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
				`ALTER TABLE dst."T1" ALTER COLUMN "a" SET NOT NULL`,
				`ALTER TABLE dst."T1" ALTER COLUMN "a" ADD GENERATED ALWAYS AS IDENTITY`,
				`ALTER TABLE dst."T1" ALTER COLUMN "b" SET GENERATED ALWAYS`,
				`ALTER TABLE dst."T1" ALTER COLUMN "c" DROP IDENTITY IF EXISTS`,
				`ALTER TABLE dst."T1" ALTER COLUMN "c" DROP NOT NULL`,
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
				`ALTER TABLE dst."T1" ALTER COLUMN "g" SET EXPRESSION AS ((a * 4))`,
				`ALTER TABLE dst."T1" ALTER COLUMN "h" DROP EXPRESSION`,
				`ALTER TABLE dst."T1" ALTER COLUMN "t" SET STORAGE DEFAULT`,
				`ALTER TABLE dst."T1" ALTER COLUMN "t" SET COMPRESSION lz4`,
				`ALTER TABLE dst."T1" ALTER COLUMN "t" SET STATISTICS -1`,
			},
		},
		{
			name: "type change resets storage",
			pre:  []Column{withCol(col(1, "t", "text"), func(c *Column) { c.Storage = ptr("e") })},
			post: []Column{col(1, "t", "character varying(5)")},
			want: []string{`ALTER TABLE dst."T1" ALTER COLUMN "t" TYPE character varying(5) USING "t"::character varying(5)`},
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
				withCol(col(6, "s", "text"), func(c *Column) { c.Storage, c.Statistics, c.Comment = ptr("m"), ptr(10), ptr("it's") }),
			},
			want: []string{
				`ALTER TABLE dst."T1" ADD COLUMN "d" text COLLATE pg_catalog."C" DEFAULT 'x'::text NOT NULL`,
				`ALTER TABLE dst."T1" ADD COLUMN "g" int GENERATED ALWAYS AS ((id * 2)) STORED`,
				`ALTER TABLE dst."T1" ADD COLUMN "v" int GENERATED ALWAYS AS ((id * 3)) VIRTUAL`,
				`ALTER TABLE dst."T1" ADD COLUMN "i" int GENERATED BY DEFAULT AS IDENTITY NOT NULL`,
				`ALTER TABLE dst."T1" ADD COLUMN "s" text`,
				`ALTER TABLE dst."T1" ALTER COLUMN "s" SET STORAGE MAIN`,
				`ALTER TABLE dst."T1" ALTER COLUMN "s" SET STATISTICS 10`,
				`COMMENT ON COLUMN dst."T1"."s" IS 'it''s'`,
			},
		},
		{
			name: "dropped column, no cascade",
			pre:  []Column{id, col(2, "gone", "int")},
			post: []Column{id},
			want: []string{`ALTER TABLE dst."T1" DROP COLUMN "gone"`},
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

func TestPlanDiffOrder(t *testing.T) {
	pre := table(col(1, "id", "bigint"), col(2, "a", "int"), col(3, "old", "int"))
	pre.Constraints = []Constraint{{OID: 10, Name: "c1", Type: "c", Def: "CHECK ((a > 0))", Validated: true, IsLocal: true}}
	pre.Indexes = []Index{{OID: 20, Name: "i1", Using: ptr("btree (a)"), Valid: true}}
	post := table(col(1, "id", "bigint"), col(2, "a2", "bigint"), col(4, "new", "int"))
	post.Constraints = []Constraint{{OID: 11, Name: "c2", Type: "c", Def: "CHECK ((new > 0))", Validated: true, IsLocal: true}}
	post.Indexes = []Index{{OID: 21, Name: "i2", Using: ptr("btree (new)"), Valid: true}}
	post.Triggers = []Trigger{{OID: 30, Name: "tg", Def: trigDef("tg", "AFTER INSERT", "app.t1"), Enabled: "O"}}
	require.Equal(t, []string{
		`ALTER TABLE dst."T1" RENAME COLUMN "a" TO "a2"`,
		`ALTER TABLE dst."T1" DROP CONSTRAINT IF EXISTS "c1"`,
		`DROP INDEX IF EXISTS "dst"."i1"`,
		`ALTER TABLE dst."T1" ALTER COLUMN "a2" TYPE bigint USING "a2"::bigint`,
		`ALTER TABLE dst."T1" ADD COLUMN "new" int`,
		`ALTER TABLE dst."T1" DROP COLUMN "old"`,
		`ALTER TABLE dst."T1" ADD CONSTRAINT "c2" CHECK ((new > 0))`,
		`CREATE INDEX "i2" ON dst."T1" USING btree (new)`,
		`CREATE TRIGGER tg AFTER INSERT ON dst."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
	}, sqls(planDiff(t, pre, post)))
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
		`ALTER TABLE dst."T1" RENAME CONSTRAINT "renamed" TO "renamed2"`,
		`ALTER TABLE dst."T1" DROP CONSTRAINT IF EXISTS "changed"`,
		`ALTER TABLE dst."T1" DROP CONSTRAINT IF EXISTS "dropped"`,
		`ALTER TABLE dst."T1" VALIDATE CONSTRAINT "validated"`,
		`ALTER TABLE dst."T1" ADD CONSTRAINT "added_pk" PRIMARY KEY (a)`,
		`ALTER TABLE dst."T1" ADD CONSTRAINT "changed" CHECK ((a > 2))`,
		`ALTER TABLE dst."T1" ADD CONSTRAINT "added_fk" FOREIGN KEY (a) REFERENCES app.t0(id)`,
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
	}
	post := table(col(1, "a", "int"))
	post.Indexes = []Index{
		ix(1, "new_name", "btree (a)"),
		ix(2, "changed", "btree (a) WHERE (a > 0)"),
		ix(44, "reindexed", "btree (a)"),
		{OID: 6, Name: "uniq", Using: ptr("btree (lower(a::text))"), Valid: true, Unique: true},
		{OID: 7, Name: "invalid", Using: ptr("btree (a)"), Valid: false},
		{OID: 8, Name: "child", Using: ptr("btree (a)"), Valid: true, ParentIndexOID: ptr(OID(80))},
		{OID: 9, Name: "no_using", Def: "CREATE INDEX no_using ON weird", Valid: true},
	}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`ALTER INDEX "dst"."old_name" RENAME TO "new_name"`,
		`DROP INDEX IF EXISTS "dst"."changed"`,
		`DROP INDEX IF EXISTS "dst"."dropped"`,
		`CREATE INDEX "changed" ON dst."T1" USING btree (a) WHERE (a > 0)`,
		`CREATE UNIQUE INDEX "uniq" ON dst."T1" USING btree (lower(a::text))`,
	}, sqls(plan))
	require.Len(t, pages(plan), 1)
}

func TestPlanTriggersAndPolicies(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.Triggers = []Trigger{
		{OID: 1, Name: "t_rename", Def: "CREATE TRIGGER t_rename BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 2, Name: "t_change", Def: "CREATE TRIGGER t_change BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 3, Name: "t_drop", Def: "CREATE TRIGGER t_drop BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 4, Name: "t_toggle", Def: "CREATE TRIGGER t_toggle BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
	}
	pre.Policies = []Policy{
		{OID: 10, Name: "p_change", Cmd: "r", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 11, Name: "p_drop", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 12, Name: "p_rename", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
	}
	post := table(col(1, "a", "int"))
	post.QName = "app.t1_renamed" // the table itself was renamed earlier: definitions name it differently
	post.Triggers = []Trigger{
		{OID: 1, Name: "t_renamed", Def: trigDef("t_renamed", "BEFORE INSERT", "app.t1_renamed"), Enabled: "O"},
		{OID: 2, Name: "t_change", Def: trigDef("t_change", "AFTER INSERT", "app.t1_renamed"), Enabled: "O"},
		{OID: 4, Name: "t_toggle", Def: trigDef("t_toggle", "BEFORE INSERT", "app.t1_renamed"), Enabled: "A"},
		{OID: 5, Name: "t_new", Def: trigDef("t_new", "AFTER UPDATE OF a", "app.t1_renamed"), Enabled: "R"},
		{OID: 6, Name: "t_inherited", Def: "CREATE TRIGGER x ON app.t1_renamed", InheritedFrom: ptr(OID(60)), Enabled: "O"},
	}
	post.Policies = []Policy{
		{OID: 10, Name: "p_change", Cmd: "w", Roles: []string{"bob", "public"}, Using: ptr("(a > 0)"), WithCheck: ptr("(a < 9)")},
		{OID: 12, Name: "p_renamed", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 13, Name: "p_new", Cmd: "a", Roles: []string{"carol"}, WithCheck: ptr("true"), Permissive: true},
	}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`DROP TRIGGER IF EXISTS "t_change" ON dst."T1"`,
		`DROP TRIGGER IF EXISTS "t_drop" ON dst."T1"`,
		`DROP POLICY IF EXISTS "p_change" ON dst."T1"`,
		`DROP POLICY IF EXISTS "p_drop" ON dst."T1"`,
		`CREATE TRIGGER t_change AFTER INSERT ON dst."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
		`CREATE TRIGGER t_new AFTER UPDATE OF a ON dst."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
		`ALTER TABLE dst."T1" ENABLE REPLICA TRIGGER "t_new"`,
		`ALTER TRIGGER "t_rename" ON dst."T1" RENAME TO "t_renamed"`,
		`ALTER TABLE dst."T1" ENABLE ALWAYS TRIGGER "t_toggle"`,
		`CREATE POLICY "p_change" ON dst."T1" AS RESTRICTIVE FOR UPDATE TO "bob", PUBLIC USING ((a > 0)) WITH CHECK ((a < 9))`,
		`CREATE POLICY "p_new" ON dst."T1" AS PERMISSIVE FOR INSERT TO "carol" WITH CHECK (true)`,
		`ALTER POLICY "p_rename" ON dst."T1" RENAME TO "p_renamed"`,
	}, sqls(plan))
	var roles [][]string
	for _, st := range plan.Statements {
		if st.RequiresRoles != nil {
			roles = append(roles, st.RequiresRoles)
		}
	}
	require.Equal(t, [][]string{{"bob"}, {"carol"}}, roles)

	// a trigger definition that does not name the table pages
	post2 := table(col(1, "a", "int"))
	post2.Triggers = []Trigger{{OID: 9, Name: "odd", Def: trigDef("odd", "BEFORE INSERT", "other.t"), Enabled: "D"}}
	plan = planDiff(t, table(col(1, "a", "int")), post2)
	require.Empty(t, plan.Statements)
	require.Len(t, pages(plan), 1)
}

func TestPlanTableSettings(t *testing.T) {
	pre := table(col(1, "a", "int"), col(2, "b", "int"))
	pre.Reloptions = []string{"fillfactor=70", "autovacuum_enabled=false"}
	pre.Comment = ptr("old")
	pre.Columns[1].Comment = ptr("b")
	pre.ACL = []string{"alice=arwdDxtm/alice", "bob=r/alice", "=r/alice", `"we""ird"=arw*/alice`}
	pre.Constraints = []Constraint{{OID: 1, Name: "k", Type: "u", Def: "UNIQUE (a)", Validated: true, IsLocal: true}}
	pre.Indexes = []Index{{OID: 2, Name: "k", Using: ptr("btree (a)"), Valid: true, Unique: true, ConstraintOID: ptr(OID(1))}}
	post := table(col(1, "a", "int"), col(2, "b", "int"))
	post.RLS, post.RLSForced = true, true
	post.Reloptions = []string{"fillfactor=80", "toast.autovacuum_enabled=true"}
	post.ReplicaIdentity = "i"
	post.Columns[1].Comment = nil
	post.Owner = "dave"
	post.ACL = []string{"dave=arwdDxtm/dave", "bob=r*a/dave", `"we""ird"=r/dave`, "carol=D/dave"}
	post.Constraints = []Constraint{{OID: 1, Name: "k", Type: "u", Def: "UNIQUE (a)", Validated: true, IsLocal: true, Comment: ptr("key")}}
	post.Indexes = []Index{{
		OID: 2, Name: "k", Using: ptr("btree (a)"), Valid: true, Unique: true, ConstraintOID: ptr(OID(1)), ReplicaIdentity: true,
	}}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`COMMENT ON COLUMN dst."T1"."b" IS NULL`,
		`COMMENT ON CONSTRAINT "k" ON dst."T1" IS 'key'`,
		`ALTER TABLE dst."T1" ENABLE ROW LEVEL SECURITY`,
		`ALTER TABLE dst."T1" SET (fillfactor='80', toast.autovacuum_enabled='true')`,
		`ALTER TABLE dst."T1" RESET (autovacuum_enabled)`,
		`ALTER TABLE dst."T1" REPLICA IDENTITY USING INDEX "k"`,
		`COMMENT ON TABLE dst."T1" IS NULL`,
		`ALTER TABLE dst."T1" OWNER TO "dave"`,
		`REVOKE SELECT ON TABLE dst."T1" FROM PUBLIC`,
		`GRANT INSERT ON TABLE dst."T1" TO "bob"`,
		`GRANT SELECT ON TABLE dst."T1" TO "bob" WITH GRANT OPTION`,
		`GRANT TRUNCATE ON TABLE dst."T1" TO "carol"`,
		`REVOKE INSERT, UPDATE ON TABLE dst."T1" FROM "we""ird"`,
	}, sqls(plan))
	require.Equal(t, []string{"FORCE ROW LEVEL SECURITY is not applied to the destination table: " +
		"it would subject PeerDB's own writes to the policies"}, infos(plan))
	require.Equal(t, []string{"dave"}, plan.Statements[7].RequiresRoles)
	require.Equal(t, []string{"we\"ird"}, plan.Statements[12].RequiresRoles)
	require.Nil(t, plan.Statements[8].RequiresRoles)
}

func TestParseACL(t *testing.T) {
	g, err := parseACL([]string{"=r/o", `"a b"=r*w/o`, "x=arwdDxtm/o", "x=d*/p"})
	require.NoError(t, err)
	require.Equal(t, grants{
		"":    {'r': false},
		"a b": {'r': true, 'w': false},
		"x":   {'a': false, 'r': false, 'w': false, 'd': true, 'D': false, 'x': false, 't': false, 'm': false},
	}, g)
	_, err = parseACL([]string{"x=rZ/o"})
	require.Error(t, err)
	g, err = parseACL(nil)
	require.NoError(t, err)
	require.Empty(t, g)
}

func TestPlanDependencies(t *testing.T) {
	post := table(col(1, "a", "int"))
	post.DependsOn = Dependencies{
		Extensions: []string{"btree_gist"},
		Types: []TypeState{
			{
				OID: 30, Schema: "s2", Name: "pt", QName: "s2.pt", TypType: "c",
				Attributes: []TypeAttribute{{Attnum: 1, Name: "X y", Type: "integer"}, {Attnum: 2, Name: "m", Type: "app.mood", TypeOID: 10}},
			},
			{
				OID: 20, Schema: "app", Name: "pos", QName: "app.pos", TypType: "d", BaseType: ptr("integer"),
				Default: ptr("1"), NotNull: true, Comment: ptr("d"),
				Constraints: []DomainConstraint{{Name: "pos_check", Def: "CHECK ((VALUE > 0)) NOT VALID"}},
			},
			{
				OID: 10, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e",
				EnumLabels: []EnumLabel{{OID: 1, Label: "it's"}, {OID: 2, Label: "ok"}, {OID: 3, Label: "happy"}},
			},
			{OID: 40, Schema: "app", Name: "rng", QName: "app.rng", TypType: "r", RangeSubtype: ptr("numeric")},
		},
		Functions: []FunctionState{
			{
				OID: 50, Schema: "app", Name: "f", Identity: "app.f(integer)", Kind: "f",
				Def: ptr("CREATE OR REPLACE FUNCTION app.f(integer)\n ...\n"),
			},
			{OID: 51, Schema: "app", Name: "agg", Identity: "app.agg(integer)", Kind: "a"},
		},
		Sequences: []SequenceState{
			{
				OID: 60, Schema: "app", Name: "s", QName: "app.s", Type: "bigint",
				Increment: 5, Min: 1, Max: 100, Start: 2, Cache: 1, Cycle: true,
			},
			{OID: 61, Schema: "app", Name: "t1_id_seq", QName: "app.t1_id_seq", Type: "integer", Identity: true},
		},
	}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		`CREATE SCHEMA IF NOT EXISTS "s2"`,
		`CREATE EXTENSION IF NOT EXISTS "btree_gist"`,
		`CREATE TYPE app.mood AS ENUM ('it''s', 'ok', 'happy')`,
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'it''s' BEFORE 'ok'`,
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'ok' AFTER 'it''s'`,
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'happy' AFTER 'ok'`,
		`CREATE DOMAIN app.pos AS integer DEFAULT 1 NOT NULL CONSTRAINT "pos_check" CHECK ((VALUE > 0))`,
		`COMMENT ON DOMAIN app.pos IS 'd'`,
		`CREATE TYPE s2.pt AS ("X y" integer, "m" app.mood)`,
		`CREATE TYPE app.rng AS RANGE (subtype = numeric)`,
		"CREATE OR REPLACE FUNCTION app.f(integer)\n ...",
		"CREATE SEQUENCE IF NOT EXISTS app.s AS bigint INCREMENT BY 5 MINVALUE 1 MAXVALUE 100 START WITH 2 CACHE 1 CYCLE",
	}, sqls(plan))
	st := plan.Statements
	require.Equal(t, &ObjectRef{Kind: KindSchema, Name: "app"}, st[0].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindExtension, Name: "btree_gist"}, st[2].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, st[3].OnlyIfMissing)
	require.True(t, st[4].Hoist)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, st[4].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.f(integer)"}, st[11].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindRelation, Name: "app.s"}, st[12].OnlyIfMissing)
	require.Len(t, pages(plan), 1) // the aggregate
}

func TestPlanStandaloneObjects(t *testing.T) {
	enum := func(labels ...EnumLabel) *TypeState {
		return &TypeState{OID: 10, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e", EnumLabels: labels}
	}
	composite := func(name string, attrs ...TypeAttribute) *TypeState {
		return &TypeState{OID: 20, Schema: "app", Name: name, QName: "app." + name, TypType: "c", Attributes: attrs}
	}
	domain := &TypeState{
		OID: 30, Schema: "app", Name: "pos", QName: "app.pos", TypType: "d", BaseType: ptr("integer"),
		Constraints: []DomainConstraint{
			{Name: "a", Def: "CHECK ((VALUE > 0)) NOT VALID"},
			{Name: "b", Def: "CHECK ((VALUE > 1))", Validated: true},
		},
	}
	domain2 := &TypeState{
		OID: 30, Schema: "other", Name: "pos", QName: "other.pos", TypType: "d", BaseType: ptr("integer"),
		Default: ptr("5"), NotNull: true, Comment: ptr("c"),
		Constraints: []DomainConstraint{
			{Name: "a", Def: "CHECK ((VALUE > 0))", Validated: true},
			{Name: "c", Def: "CHECK ((VALUE < 9))", Validated: true},
		},
	}
	msg := &Message{
		Types: []TypeChange{
			{
				OID: 10,
				Pre: enum(EnumLabel{OID: 1, Label: "sad"}, EnumLabel{OID: 2, Label: "ok"}),
				Post: enum(EnumLabel{OID: 3, Label: "first"}, EnumLabel{OID: 1, Label: "blue"},
					EnumLabel{OID: 2, Label: "ok"}, EnumLabel{OID: 4, Label: "last"}),
			},
			{
				OID: 20,
				Pre: composite("pt", TypeAttribute{Attnum: 1, Name: "x", Type: "integer"},
					TypeAttribute{Attnum: 2, Name: "y", Type: "integer"}),
				Post: composite("pt2", TypeAttribute{Attnum: 1, Name: "x1", Type: "bigint"},
					TypeAttribute{Attnum: 3, Name: "z", Type: "text"}),
			},
			{OID: 30, Pre: domain, Post: domain2},
			{OID: 40, Post: enum()},                                     // created: nothing until a mirrored table uses it
			{OID: 50, Pre: &TypeState{TypType: "d", QName: "app.gone"}}, // dropped: handled with the drops
		},
		Functions: []FunctionState{
			{OID: 1, Identity: "app.f()", Def: ptr("CREATE OR REPLACE FUNCTION app.f() ...")},
			{OID: 1, Identity: "app.f()", Def: ptr("CREATE OR REPLACE FUNCTION app.f() ...")},
			{OID: 2, Identity: "app.agg(integer)", Kind: "a"},
		},
		Sequences: []SequenceState{
			{OID: 5, QName: "app.s", Type: "integer", Increment: 1, Min: 1, Max: 10, Start: 1, Cache: 1},
			{OID: 6, QName: "app.t_id_seq", Identity: true},
		},
		Dropped: []DroppedObject{
			{ObjectType: "type", Identity: "app.gone", ObjID: 50, Original: true},
			{ObjectType: "type", Identity: "app.gone[]", ObjID: 51},
			{ObjectType: "function", Identity: "app.g(integer)", Normal: true},
			{ObjectType: "sequence", Identity: "app.owned_seq"},
			{ObjectType: "sequence", Identity: "app.s9", Original: true},
			{ObjectType: "type", Identity: "app.t9", Normal: true},
		},
	}
	plan, err := PlanMessage(msg, t1Resolver)
	require.NoError(t, err)
	require.Equal(t, []string{
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'first' BEFORE 'blue'",
		"ALTER TYPE app.mood RENAME VALUE 'sad' TO 'blue'",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'last' AFTER 'ok'",
		`ALTER TYPE app.pt RENAME TO "pt2"`,
		`ALTER TYPE app.pt2 RENAME ATTRIBUTE "x" TO "x1"`,
		`ALTER TYPE app.pt2 ALTER ATTRIBUTE "x1" TYPE bigint`,
		`ALTER TYPE app.pt2 DROP ATTRIBUTE IF EXISTS "y"`,
		`ALTER TYPE app.pt2 ADD ATTRIBUTE "z" text`,
		`ALTER DOMAIN app.pos SET SCHEMA "other"`,
		`ALTER DOMAIN other.pos DROP CONSTRAINT IF EXISTS "b"`,
		`ALTER DOMAIN other.pos SET DEFAULT 5`,
		`ALTER DOMAIN other.pos SET NOT NULL`,
		`ALTER DOMAIN other.pos VALIDATE CONSTRAINT "a"`,
		`ALTER DOMAIN other.pos ADD CONSTRAINT "c" CHECK ((VALUE < 9))`,
		`COMMENT ON DOMAIN other.pos IS 'c'`,
		"CREATE OR REPLACE FUNCTION app.f() ...",
		"ALTER SEQUENCE app.s AS integer INCREMENT BY 1 MINVALUE 1 MAXVALUE 10 START WITH 1 CACHE 1 NO CYCLE",
		"DROP TYPE IF EXISTS app.t9",
		"DROP SEQUENCE IF EXISTS app.s9",
		"DROP FUNCTION IF EXISTS app.g(integer)",
		"DROP DOMAIN IF EXISTS app.gone",
	}, sqls(plan))
	for _, st := range plan.Statements {
		require.NotNil(t, st.OnlyIfExists, st.SQL)
		require.Equal(t, strings.Contains(st.SQL, "ADD VALUE"), st.Hoist, st.SQL)
	}
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.pt"}, plan.Statements[3].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.pt2"}, plan.Statements[4].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.f()"}, plan.Statements[15].OnlyIfExists)
}

func TestPlanViews(t *testing.T) {
	resolver := mapResolver{
		1: {DestinationTable: `"app"."t1"`},
		2: {DestinationTable: "elsewhere.t2"},
	}
	view := func(oid OID, kind, def string, rels []RelRef, cols ...Column) *TableState {
		return &TableState{
			OID: oid, Schema: "app", Name: "v", QName: "app.v", Relkind: kind, ViewDef: ptr(def), Columns: cols,
			DependsOn: Dependencies{Relations: rels},
		}
	}
	t1 := []RelRef{{OID: 1, QName: "app.t1"}, {OID: 3, QName: "app.lookup"}}
	plan := func(tag string, changes ...TableChange) Plan {
		p, err := PlanMessage(&Message{Tag: tag, Tables: changes}, resolver)
		require.NoError(t, err)
		return p
	}

	p := plan("CREATE VIEW", TableChange{OID: 9, Post: view(9, "v", " SELECT id\n   FROM app.t1;", t1, col(1, "id", "bigint"))})
	require.Equal(t, []string{"CREATE OR REPLACE VIEW app.v AS SELECT id\n   FROM app.t1"}, sqls(p))
	require.Equal(t, []ObjectRef{{Kind: KindRelation, Name: "app.lookup"}}, p.Statements[0].OnlyIfAllExist)

	pre := view(9, "v", " SELECT id, a FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "text"))
	added := view(9, "v", " SELECT id, a, b FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "text"), col(3, "b", "int"))
	p = plan("CREATE VIEW", TableChange{OID: 9, Pre: pre, Post: added})
	require.Equal(t, []string{"CREATE OR REPLACE VIEW app.v AS SELECT id, a, b FROM app.t1"}, sqls(p))
	retyped := view(9, "v", " SELECT id, a::int FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "integer"))
	retyped.Reloptions = []string{"security_barrier=true"}
	p = plan("CREATE VIEW", TableChange{OID: 9, Pre: pre, Post: retyped})
	require.Equal(t, []string{
		"DROP VIEW IF EXISTS app.v",
		"CREATE VIEW app.v WITH (security_barrier='true') AS SELECT id, a::int FROM app.t1",
	}, sqls(p))

	mv := view(9, "m", " SELECT count(*) AS n FROM app.t1;", t1)
	p = plan("CREATE MATERIALIZED VIEW", TableChange{OID: 9, Post: mv})
	require.Equal(t, []string{"CREATE MATERIALIZED VIEW IF NOT EXISTS app.v AS SELECT count(*) AS n FROM app.t1 WITH DATA"}, sqls(p))
	mv2 := view(9, "m", " SELECT count(*) + 1 AS n FROM app.t1;", t1)
	p = plan("CREATE MATERIALIZED VIEW", TableChange{OID: 9, Pre: mv, Post: mv2})
	require.Equal(t, []string{
		"DROP MATERIALIZED VIEW IF EXISTS app.v",
		"CREATE MATERIALIZED VIEW app.v AS SELECT count(*) + 1 AS n FROM app.t1 WITH DATA",
	}, sqls(p))
	p = plan("REFRESH MATERIALIZED VIEW", TableChange{OID: 9, Pre: mv, Post: mv})
	require.Equal(t, []string{"REFRESH MATERIALIZED VIEW app.v"}, sqls(p))
	require.Equal(t, &ObjectRef{Kind: KindRelation, Name: "app.v"}, p.Statements[0].OnlyIfExists)

	// a view on a table replicated under another name is not replicated
	p = plan("CREATE VIEW", TableChange{OID: 9, Post: view(9, "v", "SELECT 1", []RelRef{{OID: 2, QName: "app.t2"}})})
	require.Empty(t, p.Statements)
	require.Len(t, infos(p), 1)

	// dropped views, dependents first
	p, err := PlanMessage(&Message{Dropped: []DroppedObject{
		{ObjectType: "view", Identity: "app.base"},
		{ObjectType: "type", Identity: "app.base"},
		{ObjectType: "materialized view", Identity: "app.dependent"},
	}}, resolver)
	require.NoError(t, err)
	require.Equal(t, []string{"DROP MATERIALIZED VIEW IF EXISTS app.dependent", "DROP VIEW IF EXISTS app.base"}, sqls(p))
}

func TestPlanRewrites(t *testing.T) {
	pre := table(col(1, "id", "bigint"), col(2, "b", "int"))
	withDefault := table(col(1, "id", "bigint"), col(2, "b", "int"), col(3, "ts", "timestamptz"))
	withDefault.Columns[2].Default = ptr("clock_timestamp()")
	plain := table(col(1, "id", "bigint"), col(2, "b", "int"), col(3, "x", "int"))
	retyped := table(col(1, "id", "bigint"), col(2, "b", "bigint"))
	for _, tc := range []struct {
		post   *TableState
		name   string
		query  string
		reason int
		page   bool
	}{
		{name: "volatile default", post: withDefault, reason: RewriteDefaultValue, page: true},
		{name: "rewrite without values", post: plain, reason: RewriteDefaultValue},
		{name: "using", post: retyped, reason: RewriteColumnRewrite, query: "alter table t alter b type bigint using b + 1", page: true},
		{name: "type change without using", post: retyped, reason: RewriteColumnRewrite, query: "alter table t alter b type bigint"},
		{name: "set logged", post: pre, reason: RewriteAlterPersistence, query: "USING"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := PlanMessage(&Message{Tag: "ALTER TABLE", Query: tc.query, Tables: []TableChange{
				{OID: t1OID, Pre: pre, Post: tc.post, Rewritten: ptr(tc.reason)},
			}}, t1Resolver)
			require.NoError(t, err)
			if tc.page {
				require.Equal(t, []string{rewriteNotice}, pages(plan))
				require.NotEmpty(t, plan.Statements)
			} else {
				require.Empty(t, pages(plan))
			}
		})
	}
}

func TestPlanMessageOrder(t *testing.T) {
	pre := table(col(1, "id", "bigint"), col(2, "p", "app.pt"))
	post := table(col(1, "id", "bigint"))
	post.DependsOn.Sequences = []SequenceState{{OID: 5, Schema: "app", QName: "app.s", Type: "bigint"}}
	plan, err := PlanMessage(&Message{
		Event: "sql_drop", Tag: "DROP TYPE",
		Dropped: []DroppedObject{
			{ObjectType: "type", Identity: "app.pt", Original: true},
			{ObjectType: "table column", Identity: "app.t1.p", Normal: true},
			{ObjectType: "view", Identity: "app.v", Normal: true},
		},
		Tables: []TableChange{{OID: t1OID, Pre: pre, Post: post}},
		Types:  []TypeChange{{OID: 7, Pre: &TypeState{TypType: "c"}}},
	}, t1Resolver)
	require.NoError(t, err)
	require.Equal(t, []string{
		"DROP VIEW IF EXISTS app.v",
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE SEQUENCE IF NOT EXISTS app.s AS bigint INCREMENT BY 0 MINVALUE 0 MAXVALUE 0 START WITH 0 CACHE 0 NO CYCLE",
		`ALTER TABLE dst."T1" DROP COLUMN "p"`,
		"DROP TYPE IF EXISTS app.pt",
	}, sqls(plan))
}

func TestQNames(t *testing.T) {
	require.Equal(t, []string{"My Schema", "t.x", `a"b`}, splitQName(`"My Schema"."t.x"."a""b"`))
	require.Equal(t, `"app"."t1"`, normQName("App.t1"))
	require.Equal(t, normQName(`"app"."t1"`), normQName("app.t1"))
	require.Equal(t, `"dst".`, schemaPrefix(`dst."T1"`))
	require.Empty(t, schemaPrefix("t1"))
}
