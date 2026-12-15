package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanPolicies(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.Policies = []Policy{
		{OID: 10, Name: "p_change", Cmd: "r", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 11, Name: "p_drop", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 12, Name: "p_rename", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
	}
	post := table(col(1, "a", "int"))
	post.Policies = []Policy{
		{OID: 10, Name: "p_change", Cmd: "w", Roles: []string{"bob", "public"}, Using: ptr("(a > 0)"), WithCheck: ptr("(a < 9)")},
		{OID: 12, Name: "p_renamed", Cmd: "*", Roles: []string{"public"}, Using: ptr("true"), Permissive: true},
		{OID: 13, Name: "p_new", Cmd: "a", Roles: []string{"carol"}, WithCheck: ptr("true"), Permissive: true},
	}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`DROP POLICY IF EXISTS "p_change" ON "dst"."T1"`,
		`DROP POLICY IF EXISTS "p_drop" ON "dst"."T1"`,
		`CREATE POLICY "p_change" ON "dst"."T1" AS RESTRICTIVE FOR UPDATE TO "bob", PUBLIC USING ((a > 0)) WITH CHECK ((a < 9))`,
		`CREATE POLICY "p_new" ON "dst"."T1" AS PERMISSIVE FOR INSERT TO "carol" WITH CHECK (true)`,
		`ALTER POLICY "p_rename" ON "dst"."T1" RENAME TO "p_renamed"`,
	}, sqls(plan))
	var roles [][]string
	for _, st := range plan.Statements {
		if st.RequiresRoles != nil {
			roles = append(roles, st.RequiresRoles)
		}
	}
	require.Equal(t, [][]string{{"bob"}, {"carol"}}, roles)
}

func TestPlanPolicyRolesSplit(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.Policies = []Policy{{OID: 10, Name: "p", Cmd: "r", Roles: []string{"a b"}, Using: ptr("true"), Permissive: true}}
	post := table(col(1, "a", "int"))
	post.Policies = []Policy{{OID: 10, Name: "p", Cmd: "r", Roles: []string{"a", "b"}, Using: ptr("true"), Permissive: true}}
	require.Equal(t, []string{
		`DROP POLICY IF EXISTS "p" ON "dst"."T1"`,
		`CREATE POLICY "p" ON "dst"."T1" AS PERMISSIVE FOR SELECT TO "a", "b" USING (true)`,
	}, sqls(planDiff(t, pre, post)))
}

func TestPlanRowSecurity(t *testing.T) {
	post := table(col(1, "a", "int"))
	post.RLS, post.RLSForced = true, true
	plan := planDiff(t, table(col(1, "a", "int")), post)
	require.Equal(t, []string{`ALTER TABLE "dst"."T1" ENABLE ROW LEVEL SECURITY`}, sqls(plan))
	require.Equal(t, []string{"FORCE ROW LEVEL SECURITY is not applied to the destination table: " +
		"it would subject PeerDB's own writes to the policies"}, infos(plan))

	plan = planDiff(t, post, table(col(1, "a", "int")))
	require.Equal(t, []string{`ALTER TABLE "dst"."T1" DISABLE ROW LEVEL SECURITY`}, sqls(plan))
}
