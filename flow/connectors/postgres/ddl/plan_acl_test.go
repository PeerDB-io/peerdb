package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseACL(t *testing.T) {
	g, granted, err := parseACL([]string{"=r/o", `"a b"=r*w/o`, "x=arwdDxtm/o", "x=d*/p", `p=r/"a b"`, "o=r*/o"})
	require.NoError(t, err)
	require.Equal(t, grants{
		"":    {'r': false},
		"a b": {'r': true, 'w': false},
		"x":   {'a': false, 'r': false, 'w': false, 'd': true, 'D': false, 'x': false, 't': false, 'm': false},
		"p":   {'r': false},
		"o":   {'r': true},
	}, g)
	require.Equal(t, map[string]map[byte]struct{}{
		"o":   {'r': {}, 'w': {}, 'a': {}, 'd': {}, 'D': {}, 'x': {}, 't': {}, 'm': {}},
		"p":   {'d': {}},
		"a b": {'r': {}},
	}, granted)
	for _, item := range []string{"x=rZ/o", "x=r", `x=r/"o`, `x=r/"o"x`} {
		_, _, err = parseACL([]string{item})
		require.Error(t, err, item)
	}
	g, granted, err = parseACL(nil)
	require.NoError(t, err)
	require.Empty(t, g)
	require.Empty(t, granted)
}

// Revoking a privilege the grantee granted on cascades to those grants, as the source's REVOKE
// ... CASCADE did: a plain REVOKE fails on the destination with dependent privileges.
func TestPlanRevokeCascade(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.ACL = []string{"alice=arwdDxtm/alice", "role_a=r*a*/alice", "role_b=r/role_a", "role_c=r*/alice"}
	post := table(col(1, "a", "int"))
	post.ACL = []string{"alice=arwdDxtm/alice", "role_a=a*/alice", "role_c=r/alice"}
	require.Equal(t, []string{
		`REVOKE SELECT ON TABLE "dst"."T1" FROM "role_a" CASCADE`,
		`REVOKE SELECT ON TABLE "dst"."T1" FROM "role_b"`,
		`REVOKE GRANT OPTION FOR SELECT ON TABLE "dst"."T1" FROM "role_c"`,
	}, sqls(planDiff(t, pre, post)))

	// losing only the grant option cascades too
	post.ACL = []string{"alice=arwdDxtm/alice", "role_a=ra*/alice", "role_c=r*/alice"}
	require.Equal(t, []string{
		`REVOKE GRANT OPTION FOR SELECT ON TABLE "dst"."T1" FROM "role_a" CASCADE`,
		`REVOKE SELECT ON TABLE "dst"."T1" FROM "role_b"`,
	}, sqls(planDiff(t, pre, post)))
}

func TestPlanOwnershipAndACL(t *testing.T) {
	pre := table(col(1, "a", "int"))
	pre.ACL = []string{"alice=arwdDxtm/alice", "bob=r/alice", "=r/alice", `"we""ird"=arw*/alice`}
	post := table(col(1, "a", "int"))
	post.Owner = "dave"
	post.ACL = []string{"dave=arwdDxtm/dave", "bob=r*a/dave", `"we""ird"=r/dave`, "carol=D/dave"}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`ALTER TABLE "dst"."T1" OWNER TO "dave"`,
		`REVOKE SELECT ON TABLE "dst"."T1" FROM PUBLIC`,
		`GRANT INSERT ON TABLE "dst"."T1" TO "bob"`,
		`GRANT SELECT ON TABLE "dst"."T1" TO "bob" WITH GRANT OPTION`,
		`GRANT TRUNCATE ON TABLE "dst"."T1" TO "carol"`,
		`REVOKE INSERT, UPDATE ON TABLE "dst"."T1" FROM "we""ird"`,
	}, sqls(plan))
	require.Equal(t, []string{"dave"}, plan.Statements[0].RequiresRoles)
	require.Nil(t, plan.Statements[1].RequiresRoles)
	require.Equal(t, []string{"we\"ird"}, plan.Statements[5].RequiresRoles)
}
