package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
