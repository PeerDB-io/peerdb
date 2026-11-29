package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseMessage(t *testing.T) {
	payload := []byte(`{"v": 1, "event": "ddl_command_end", "tag": "ALTER TABLE",
		"commands": [{"classid": "pg_class", "objid": "16390", "objsubid": 0, "command_tag": "ALTER TABLE",
		  "object_type": "table", "schema": "app", "identity": "app.t1", "owning_relation": "16390"}],
		"dropped": [], "types": [], "functions": [], "sequences": [],
		"tables": [{"oid": "16390", "rewritten": null,
		  "pre": null,
		  "post": {"oid": "16390", "schema": "app", "name": "t1", "qname": "app.t1", "relkind": "r",
		    "columns": [{"attnum": 1, "name": "id", "type": "bigint", "type_oid": "20", "not_null": true}]}}],
		"search_path": "\"$user\", public", "query": "ALTER TABLE app.t1 ..."}`)
	content := append([]byte(MAC("k3y", payload)+":"), payload...)

	msg, err := ParseMessage("k3y", content)
	require.NoError(t, err)
	require.Equal(t, "ALTER TABLE", msg.Tag)
	require.Equal(t, OID(16390), *msg.Commands[0].ObjID)
	require.Nil(t, msg.Tables[0].Pre)
	require.Equal(t, OID(16390), msg.Tables[0].Post.OID)
	require.Equal(t, OID(20), msg.Tables[0].Post.Columns[0].TypeOID)

	_, err = ParseMessage("other key", content)
	require.ErrorIs(t, err, ErrBadMAC)
	_, err = ParseMessage("k3y", append([]byte("deadbeef:"), payload...))
	require.ErrorIs(t, err, ErrBadMAC)
	_, err = ParseMessage("k3y", payload)
	require.ErrorIs(t, err, ErrBadMAC)
	tampered := append([]byte(nil), content...)
	tampered[len(tampered)-3] = 'X'
	_, err = ParseMessage("k3y", tampered)
	require.ErrorIs(t, err, ErrBadMAC)
}
