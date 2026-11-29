package ddl

import (
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func ptr[T any](v T) *T { return &v }

func TestDecodePayload(t *testing.T) {
	payload := []byte(`{"v": 1, "event": "ddl_command_end", "tag": "ALTER TABLE",
		"commands": [{"classid": "pg_class", "objid": "16390", "objsubid": 0, "command_tag": "ALTER TABLE",
		  "object_type": "table", "schema": "app", "identity": "app.t1", "owning_relation": "16390"}],
		"dropped": [], "types": [], "functions": [], "sequences": [],
		"tables": [{"oid": "16390", "rewritten": 4,
		  "post": {"oid": "16390", "schema": "app", "name": "t1", "qname": "app.t1", "relkind": "p",
		    "columns": [{"attnum": 1, "name": "id", "type": "bigint", "type_oid": "20", "not_null": true}],
		    "children": [{"oid": "16400", "schema": "App", "name": "T1_a", "bound": "FOR VALUES IN (1)"},
		                 {"oid": "16410", "schema": "app", "name": "t1_rest", "bound": "DEFAULT"}],
		    "of_type": null}}],
		"query": "ALTER TABLE app.t1 ..."}`)
	msg, err := DecodePayload(payload)
	require.NoError(t, err)
	require.Equal(t, "ALTER TABLE", msg.Tag)
	require.Equal(t, OID(16390), *msg.Commands[0].ObjID)
	require.Nil(t, msg.Tables[0].Pre)
	require.Equal(t, 4, *msg.Tables[0].Rewritten)
	post := msg.Tables[0].Post
	require.Equal(t, OID(16390), post.OID)
	require.Equal(t, OID(20), post.Columns[0].TypeOID)
	require.Equal(t, []ChildRef{
		{OID: 16400, Schema: "App", Name: "T1_a", Bound: ptr("FOR VALUES IN (1)")},
		{OID: 16410, Schema: "app", Name: "t1_rest", Bound: ptr("DEFAULT")},
	}, post.Children)
	require.Nil(t, post.OfType)

	_, err = DecodePayload([]byte(`not json`))
	require.ErrorContains(t, err, "invalid DDL message")
	_, err = DecodePayload([]byte(`{"v": 99}`))
	require.ErrorContains(t, err, "version 99")
}

// The script returns its version from a literal, because psql does not interpolate variables
// in function bodies: it must be the version this PeerDB checks for.
func TestScriptVersion(t *testing.T) {
	m := regexp.MustCompile(`(?m)^CREATE OR REPLACE FUNCTION _peerdb_ddl\.capture_version\(\) RETURNS int\n` +
		`LANGUAGE sql IMMUTABLE AS \$\$ SELECT (\d+) \$\$;$`).FindStringSubmatch(Script)
	require.NotNil(t, m, "capture_version() not found in capture.sql")
	require.Equal(t, strconv.Itoa(Version), m[1])
}

// The script is the same for every source. The role is a psql variable, quoted by psql, used only
// in the GRANTs: nothing else in the script may be filled in, in comments and function bodies
// least of all, where psql does not interpolate and a substituted name could end the comment or
// the dollar quote.
func TestScriptIsStatic(t *testing.T) {
	require.NotContains(t, Script, "{{")
	require.Regexp(t, `(?m)^GRANT USAGE ON SCHEMA _peerdb_ddl TO :"role";$`, Script)
	require.Len(t, regexp.MustCompile(`:"?role"?`).FindAllString(Script, -1), 2)
	require.Equal(t, []string{"psql", "-X", "-1", "-v", "ON_ERROR_STOP=1", "-v", `role=We"ird`, "-f", ScriptFile},
		InstallCommand(`We"ird`))
}
