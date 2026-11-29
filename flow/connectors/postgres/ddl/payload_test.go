package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodePayload(t *testing.T) {
	payload := []byte(`{"v": 1, "event": "ddl_command_end", "tag": "ALTER TABLE",
		"commands": [{"classid": "pg_class", "objid": "16390", "objsubid": 0, "command_tag": "ALTER TABLE",
		  "object_type": "table", "schema": "app", "identity": "app.t1", "owning_relation": "16390"}],
		"dropped": [], "types": [], "functions": [], "sequences": [],
		"tables": [{"oid": "16390", "rewritten": null,
		  "pre": null,
		  "post": {"oid": "16390", "schema": "app", "name": "t1", "qname": "app.t1", "relkind": "r",
		    "columns": [{"attnum": 1, "name": "id", "type": "bigint", "type_oid": "20", "not_null": true}]}}],
		"search_path": "\"$user\", public", "query": "ALTER TABLE app.t1 ..."}`)
	msg, err := DecodePayload(payload)
	require.NoError(t, err)
	require.Equal(t, "ALTER TABLE", msg.Tag)
	require.Equal(t, OID(16390), *msg.Commands[0].ObjID)
	require.Nil(t, msg.Tables[0].Pre)
	require.Equal(t, OID(16390), msg.Tables[0].Post.OID)
	require.Equal(t, OID(20), msg.Tables[0].Post.Columns[0].TypeOID)

	_, err = DecodePayload([]byte(`not json`))
	require.ErrorContains(t, err, "invalid DDL message")
	_, err = DecodePayload([]byte(`{"v": 99}`))
	require.ErrorContains(t, err, "version 99")
}
