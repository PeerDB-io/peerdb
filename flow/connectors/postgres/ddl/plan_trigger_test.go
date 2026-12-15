package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanTriggers(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.Triggers = []Trigger{
		{OID: 1, Name: "t_rename", Def: "CREATE TRIGGER t_rename BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 2, Name: "t_change", Def: "CREATE TRIGGER t_change BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 3, Name: "t_drop", Def: "CREATE TRIGGER t_drop BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 4, Name: "t_toggle", Def: "CREATE TRIGGER t_toggle BEFORE INSERT ON app.t1 FOR EACH ROW EXECUTE FUNCTION f()", Enabled: "O"},
		{OID: 7, Name: "t_same", Def: trigDef("t_same", "BEFORE UPDATE OF a", "app.t1"), Enabled: "O"},
		{OID: 10, Name: "t_off", Def: trigDef("t_off", "BEFORE INSERT", "app.t1"), Enabled: "A"},
		{OID: 11, Name: "t_on", Def: trigDef("t_on", "BEFORE INSERT", "app.t1"), Enabled: "R"},
		{OID: 12, Name: "t_origin", Def: trigDef("t_origin", "BEFORE INSERT", "app.t1"), Enabled: "A"},
	}
	post := table(col(1, "a", "int"))
	post.QName = "app.t1_renamed" // the table itself was renamed earlier: definitions name it differently
	post.Triggers = []Trigger{
		{OID: 1, Name: "t_renamed", Def: trigDef("t_renamed", "BEFORE INSERT", "app.t1_renamed"), Enabled: "O"},
		{OID: 22, Name: "t_change", Def: trigDef("t_change", "AFTER INSERT", "app.t1_renamed"), Enabled: "O"},
		// the same oid with another definition: a column it names was renamed
		{OID: 7, Name: "t_same", Def: trigDef("t_same", "BEFORE UPDATE OF a2", "app.t1_renamed"), Enabled: "O"},
		{OID: 4, Name: "t_toggle", Def: trigDef("t_toggle", "BEFORE INSERT", "app.t1_renamed"), Enabled: "A"},
		{OID: 5, Name: "t_new", Def: trigDef("t_new", "AFTER UPDATE OF a", "app.t1_renamed"), Enabled: "R"},
		{OID: 6, Name: "t_inherited", Def: "CREATE TRIGGER x ON app.t1_renamed", InheritedFrom: ptr(OID(60)), Enabled: "O"},
		{OID: 10, Name: "t_off", Def: trigDef("t_off", "BEFORE INSERT", "app.t1_renamed"), Enabled: "D"},
		{OID: 11, Name: "t_on", Def: trigDef("t_on", "BEFORE INSERT", "app.t1_renamed"), Enabled: "O"},
		{OID: 12, Name: "t_origin", Def: trigDef("t_origin", "BEFORE INSERT", "app.t1_renamed"), Enabled: "O"},
	}
	plan := planDiff(t, pre, post)
	// normalize runs as a replica, where REPLICA and ALWAYS triggers fire: on the destination, they
	// are DISABLE and ENABLE, so the rows replicated to it do not fire them again
	require.Equal(t, []string{
		`DROP TRIGGER IF EXISTS "t_change" ON "dst"."T1"`,
		`DROP TRIGGER IF EXISTS "t_drop" ON "dst"."T1"`,
		`CREATE TRIGGER t_change AFTER INSERT ON "dst"."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
		`CREATE TRIGGER t_new AFTER UPDATE OF a ON "dst"."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
		`ALTER TABLE "dst"."T1" DISABLE TRIGGER "t_new"`,
		`ALTER TABLE "dst"."T1" DISABLE TRIGGER "t_off"`,
		`ALTER TABLE "dst"."T1" ENABLE TRIGGER "t_on"`,
		`ALTER TRIGGER "t_rename" ON "dst"."T1" RENAME TO "t_renamed"`,
	}, sqls(plan))
	require.Empty(t, pages(plan))
	require.ElementsMatch(t, []Notice{
		{Object: "app.t1_renamed", Message: `app.t1 was renamed or moved to app.t1_renamed on the source; ` +
			`the destination table "dst"."T1" keeps its name`},
		{Object: "app.t1_renamed", Message: "trigger t_new is ENABLE REPLICA on the source and DISABLE on the destination, " +
			"so that rows replicated to it do not fire it again"},
		{Object: "app.t1_renamed", Message: "trigger t_toggle is ENABLE ALWAYS on the source and ENABLE on the destination, " +
			"so that rows replicated to it do not fire it again"},
	}, plan.Notices)

	// a trigger definition that does not name the table pages
	post2 := table(col(1, "a", "int"))
	post2.Triggers = []Trigger{{OID: 9, Name: "odd", Def: trigDef("odd", "BEFORE INSERT", "other.t"), Enabled: "D"}}
	plan = planDiff(t, table(col(1, "a", "int")), post2)
	require.Empty(t, plan.Statements)
	require.Len(t, pages(plan), 1)
	require.Contains(t, pages(plan)[0], "odd")
}

// CREATE OR REPLACE TRIGGER keeps the trigger's oid: the new definition is applied, unlike one
// Postgres rewrote itself (after a column rename).
func TestPlanReplacedTrigger(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.Triggers = []Trigger{{OID: 7, Name: "t", Def: trigDef("t", "BEFORE INSERT", "app.t1"), Enabled: "O"}}
	post := table(col(1, "a", "int"))
	post.Triggers = []Trigger{{OID: 7, Name: "t", Def: trigDef("t", "BEFORE INSERT OR UPDATE", "app.t1"), Enabled: "O"}}
	msg := &Message{
		Tag:      "CREATE TRIGGER",
		Commands: []Command{{ClassID: ptr("pg_trigger"), ObjID: ptr(OID(7)), ObjectType: "trigger"}},
		Tables:   []TableChange{{OID: t1OID, Pre: pre, Post: post}},
	}
	plan, err := PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		`DROP TRIGGER IF EXISTS "t" ON "dst"."T1"`,
		`CREATE TRIGGER t BEFORE INSERT OR UPDATE ON "dst"."T1" FOR EACH ROW EXECUTE FUNCTION f()`,
	}, sqls(plan))

	// the same change, made by Postgres itself under another statement
	msg.Commands, msg.Tag = nil, "ALTER TABLE"
	plan, err = PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
}
