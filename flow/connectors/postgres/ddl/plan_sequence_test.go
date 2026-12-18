package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanSequences(t *testing.T) {
	// a mirrored table's default uses a sequence; identity sequences come with their column
	post := table(col(1, "a", "int"))
	post.DependsOn.Sequences = []SequenceState{
		{OID: 60, Schema: "app", Name: "s", QName: "app.s", Type: "bigint", Increment: 5, Min: 1, Max: 100, Start: 2, Cache: 1, Cycle: true},
		{OID: 61, Schema: "app", Name: "t1_id_seq", QName: "app.t1_id_seq", Type: "integer", Identity: true},
	}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE SEQUENCE IF NOT EXISTS app.s AS bigint INCREMENT BY 5 MINVALUE 1 MAXVALUE 100 START WITH 2 CACHE 1 CYCLE",
	}, sqls(plan))
	require.Equal(t, &ObjectRef{Kind: KindRelation, Name: "app.s"}, plan.Statements[1].OnlyIfMissing)

	// standalone changes and drops apply to the sequences replicated relations use; owned
	// sequences go with their table
	states := make(objectStates)
	managed := table(col(1, "a", "int"))
	managed.DependsOn.Sequences = []SequenceState{
		{OID: 5, Schema: "app", Name: "s", QName: "app.s"}, {OID: 7, Schema: "app", Name: "s9", QName: "app.s9"},
	}
	_, err := prepareMessage(&Message{Event: EventBaseline, Tables: []TableChange{{OID: t1OID, Post: managed}}}, states)
	require.NoError(t, err)
	msg := &Message{
		Sequences: []SequenceState{
			{OID: 5, Schema: "app", Name: "s", QName: "app.s", Type: "integer", Increment: 1, Min: 1, Max: 10, Start: 1, Cache: 1},
			{OID: 6, QName: "app.t_id_seq", Identity: true},
			{OID: 8, Schema: "app", Name: "other", QName: "app.other", Type: "integer", Increment: 1, Min: 1, Max: 10, Start: 1, Cache: 1},
		},
		Dropped: []DroppedObject{
			{ClassID: "pg_class", ObjID: 9, ObjectType: "sequence", Identity: "app.owned_seq"},
			{ClassID: "pg_class", ObjID: 7, ObjectType: "sequence", Identity: "app.s9", Original: true},
			{ClassID: "pg_class", ObjID: 10, ObjectType: "sequence", Identity: "app.unrelated", Original: true},
		},
	}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	plan, err = PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		"ALTER SEQUENCE app.s AS integer INCREMENT BY 1 MINVALUE 1 MAXVALUE 10 START WITH 1 CACHE 1 NO CYCLE",
		"DROP SEQUENCE IF EXISTS app.s9",
	}, sqls(plan))
	for _, st := range plan.Statements {
		require.Equal(t, KindRelation, st.OnlyIfExists.Kind, st.SQL)
	}
	_, ok := states[objectKey{class: classSequence, oid: 7}]
	require.False(t, ok, "a dropped sequence is forgotten")
}

// A renamed or moved sequence is renamed from its stored name first: the destination has it
// under that name, and its parameters then apply under the new one.
func TestPlanSequenceRename(t *testing.T) {
	states := make(objectStates)
	managed := table(col(1, "a", "int"))
	managed.DependsOn.Sequences = []SequenceState{{OID: 5, Schema: "app", Name: "s", QName: "app.s", Type: "bigint"}}
	_, err := prepareMessage(&Message{Event: EventBaseline, Tables: []TableChange{{OID: t1OID, Post: managed}}}, states)
	require.NoError(t, err)
	rel := func(name string) *ObjectRef { return &ObjectRef{Kind: KindRelation, Name: name} }
	plan := func(schema, name, qname string) Plan {
		t.Helper()
		msg := &Message{Tag: "ALTER SEQUENCE", Sequences: []SequenceState{{
			OID: 5, Schema: schema, Name: name, QName: qname, Type: "bigint", Increment: 1, Min: 1, Max: 9, Start: 1, Cache: 1,
		}}}
		_, err := prepareMessage(msg, states)
		require.NoError(t, err)
		p, err := PlanMessage(msg, t1Targets)
		require.NoError(t, err)
		return p
	}

	require.Equal(t, []Statement{
		{SQL: `ALTER SEQUENCE app.s RENAME TO "s_new"`, OnlyIfExists: rel("app.s"), OnlyIfMissing: rel(`"app"."s_new"`)},
		{
			SQL:          "ALTER SEQUENCE app.s_new AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9 START WITH 1 CACHE 1 NO CYCLE",
			OnlyIfExists: rel("app.s_new"),
		},
	}, plan("app", "s_new", "app.s_new").Statements)

	// the stored name follows: renamed and moved again from app.s_new
	require.Equal(t, []Statement{
		{SQL: `ALTER SEQUENCE app.s_new RENAME TO "Other"`, OnlyIfExists: rel("app.s_new"), OnlyIfMissing: rel(`"app"."Other"`)},
		{
			SQL:          `ALTER SEQUENCE "app"."Other" SET SCHEMA "Elsewhere"`,
			OnlyIfExists: rel(`"app"."Other"`), OnlyIfMissing: rel(`"Elsewhere"."Other"`),
		},
		{
			SQL:          `ALTER SEQUENCE "Elsewhere"."Other" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9 START WITH 1 CACHE 1 NO CYCLE`,
			OnlyIfExists: rel(`"Elsewhere"."Other"`),
		},
	}, plan("Elsewhere", "Other", `"Elsewhere"."Other"`).Statements)
}

func TestPlanSequenceOwnership(t *testing.T) {
	seq := func(owned bool) SequenceState {
		q := SequenceState{OID: 60, Schema: "app", Name: "s", QName: "app.s", Type: "bigint"}
		if owned {
			q.OwnedBy = &OwnedBy{TableOID: 100, Attnum: 1}
		}
		return q
	}
	pre := table(col(1, "a", "int"))
	pre.DependsOn.Sequences = []SequenceState{seq(false)}
	post := table(col(1, "a", "int"))
	post.DependsOn.Sequences = []SequenceState{seq(true)}
	require.Contains(t, sqls(planDiff(t, pre, post)), `ALTER SEQUENCE app.s OWNED BY "dst"."T1"."a"`)
	require.Contains(t, sqls(planDiff(t, post, pre)), `ALTER SEQUENCE app.s OWNED BY NONE`)
}
