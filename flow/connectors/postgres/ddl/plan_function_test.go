package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanFunctions(t *testing.T) {
	// a mirrored table depends on a function, and on an aggregate that cannot be created
	post := table(col(1, "a", "int"))
	post.DependsOn.Functions = []FunctionState{
		{
			OID: 50, Schema: "app", Name: "f", Identity: "app.f(integer)", Kind: "f",
			Def: ptr("CREATE OR REPLACE FUNCTION app.f(integer)\n ...\n"),
		},
		{OID: 51, Schema: "app", Name: "agg", Identity: "app.agg(integer)", Kind: "a"},
	}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{`CREATE SCHEMA IF NOT EXISTS "app"`, "CREATE OR REPLACE FUNCTION app.f(integer)\n ..."}, sqls(plan))
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.f(integer)"}, plan.Statements[1].OnlyIfMissing)
	require.Len(t, pages(plan), 1)
	require.Contains(t, pages(plan)[0], "app.agg(integer)")

	// a standalone function is redefined and dropped only when replication manages it, because
	// a replicated relation depended on it: the destination can have an unrelated function of
	// the same signature
	states := make(objectStates)
	managed := table(col(1, "a", "int"))
	managed.DependsOn.Functions = []FunctionState{
		{OID: 1, Identity: "app.f()", Def: ptr("old")}, {OID: 3, Identity: "app.g(integer)"}, {OID: 4, Identity: "app.p()", Kind: "p"},
	}
	_, err := prepareMessage(&Message{Event: EventBaseline, Tables: []TableChange{{OID: t1OID, Post: managed}}}, states)
	require.NoError(t, err)
	f := FunctionState{OID: 1, Identity: "app.f()", Def: ptr("CREATE OR REPLACE FUNCTION app.f() ...")}
	msg := &Message{
		Functions: []FunctionState{
			f, f,
			{OID: 2, Identity: "app.agg(integer)", Kind: "a"},
			{OID: 5, Identity: "app.helper()", Def: ptr("CREATE OR REPLACE FUNCTION app.helper() ...")},
		},
		Dropped: []DroppedObject{
			{ClassID: "pg_proc", ObjID: 3, ObjectType: "function", Identity: "app.g(integer)", Normal: true},
			{ClassID: "pg_proc", ObjID: 6, ObjectType: "function", Identity: "app.helper2()", Original: true},
			{ClassID: "pg_proc", ObjID: 4, ObjectType: "procedure", Identity: "app.p()", Original: true},
		},
	}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	plan, err = PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		"CREATE OR REPLACE FUNCTION app.f() ...",
		"DROP PROCEDURE IF EXISTS app.p()",
		"DROP FUNCTION IF EXISTS app.g(integer)",
	}, sqls(plan))
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.f()"}, plan.Statements[0].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.g(integer)"}, plan.Statements[2].OnlyIfExists)

	// the replaced function's new state is stored, and dropped functions are forgotten
	stored, err := getState[FunctionState](states, classFunction, 1)
	require.NoError(t, err)
	require.Equal(t, &f, stored)
	for _, oid := range []OID{3, 4, 5, 6} {
		_, ok := states[objectKey{class: classFunction, oid: oid}]
		require.False(t, ok, oid)
	}
	// a relation's copy of a function does not replace the stored state, which is newer
	_, err = prepareMessage(&Message{Tag: "ALTER TABLE", Tables: []TableChange{{OID: t1OID, Post: managed}}}, states)
	require.NoError(t, err)
	stored, err = getState[FunctionState](states, classFunction, 1)
	require.NoError(t, err)
	require.Equal(t, &f, stored)
	_, ok := states[objectKey{class: classFunction, oid: 3}]
	require.True(t, ok, "a function a relation depends on again is managed again")
}
