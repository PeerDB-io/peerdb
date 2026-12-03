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

	// a standalone function is redefined only where it exists, and dropped functions are dropped
	msg := &Message{
		Functions: []FunctionState{
			{OID: 1, Identity: "app.f()", Def: ptr("CREATE OR REPLACE FUNCTION app.f() ...")},
			{OID: 1, Identity: "app.f()", Def: ptr("CREATE OR REPLACE FUNCTION app.f() ...")},
			{OID: 2, Identity: "app.agg(integer)", Kind: "a"},
		},
		Dropped: []DroppedObject{
			{ObjectType: "function", Identity: "app.g(integer)", Normal: true},
			{ObjectType: "procedure", Identity: "app.p()", Original: true},
		},
	}
	plan, err := PlanMessage(msg, t1Resolver)
	require.NoError(t, err)
	require.Equal(t, []string{
		"CREATE OR REPLACE FUNCTION app.f() ...",
		"DROP PROCEDURE IF EXISTS app.p()",
		"DROP FUNCTION IF EXISTS app.g(integer)",
	}, sqls(plan))
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.f()"}, plan.Statements[0].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindFunction, Name: "app.g(integer)"}, plan.Statements[2].OnlyIfExists)
}
