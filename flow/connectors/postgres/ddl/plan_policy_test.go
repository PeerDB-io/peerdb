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

// A changed restrictive policy is dropped only when its replacement can be created: dropping it
// alone would let the roles it restricts see more rows than on the source. A changed permissive
// policy is dropped either way, which only takes access away.
func TestPlanPolicyReplacementRoles(t *testing.T) {
	for _, tc := range []struct {
		name       string
		permissive bool
		dropRoles  []string
	}{
		{name: "restrictive", dropRoles: []string{"reader", "source_only"}},
		{name: "permissive", permissive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := func(roles ...string) []Policy {
				return []Policy{{OID: 10, Name: "limit_rows", Cmd: "r", Roles: roles, Using: ptr("(a > 0)"), Permissive: tc.permissive}}
			}
			pre := table(col(1, "a", "int"))
			pre.Policies = policy("reader")
			post := table(col(1, "a", "int"))
			post.Policies = policy("reader", "source_only")
			plan := planDiff(t, pre, post)
			require.Len(t, plan.Statements, 2)
			require.Equal(t, `DROP POLICY IF EXISTS "limit_rows" ON "dst"."T1"`, plan.Statements[0].SQL)
			require.Equal(t, tc.dropRoles, plan.Statements[0].RequiresRoles)
			require.Equal(t, []string{"reader", "source_only"}, plan.Statements[1].RequiresRoles)
			require.Equal(t, subRef(KindPolicy, `"dst"."T1"`, "limit_rows"), plan.Statements[1].OnlyIfMissing)
		})
	}
}
