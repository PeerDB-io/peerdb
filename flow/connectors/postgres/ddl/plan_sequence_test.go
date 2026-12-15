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

	// standalone changes apply where the sequence exists; owned sequences go with their table
	msg := &Message{
		Sequences: []SequenceState{
			{OID: 5, QName: "app.s", Type: "integer", Increment: 1, Min: 1, Max: 10, Start: 1, Cache: 1},
			{OID: 6, QName: "app.t_id_seq", Identity: true},
		},
		Dropped: []DroppedObject{
			{ObjectType: "sequence", Identity: "app.owned_seq"},
			{ObjectType: "sequence", Identity: "app.s9", Original: true},
		},
	}
	plan, err := PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		"ALTER SEQUENCE app.s AS integer INCREMENT BY 1 MINVALUE 1 MAXVALUE 10 START WITH 1 CACHE 1 NO CYCLE",
		"DROP SEQUENCE IF EXISTS app.s9",
	}, sqls(plan))
	for _, st := range plan.Statements {
		require.Equal(t, KindRelation, st.OnlyIfExists.Kind, st.SQL)
	}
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
