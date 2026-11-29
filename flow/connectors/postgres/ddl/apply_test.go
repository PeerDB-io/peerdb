package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

func TestDeriveTableSchema(t *testing.T) {
	base := &protos.TableSchema{
		TableIdentifier:   "app.t1",
		System:            protos.TypeSystem_PG,
		PrimaryKeyColumns: []string{"id"},
		Columns:           []*protos.FieldDescription{{Name: "id", Type: "int8"}, {Name: "a", Type: "text"}},
	}
	generated := "(b * 2)"
	post := &TableState{
		ReplicaIdentity: "d",
		Columns: []Column{
			{Attnum: 1, Name: "id", Type: "bigint", NotNull: true},
			{Attnum: 2, Name: "a_renamed", Type: "text"},
			{Attnum: 3, Name: "b", Type: "app.mood"},
			{Attnum: 4, Name: "f", Type: "bigint", Generated: &generated},
			{Attnum: 5, Name: "secret", Type: "text"},
		},
		Indexes: []Index{{Name: "t1_pkey", Primary: true, KeyColumns: []string{"id", "b"}}},
	}
	target := Target{ExcludedColumns: map[string]struct{}{"secret": {}}}

	schema := DeriveTableSchema(base, post, target)
	names := make([]string, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		names = append(names, col.Name)
	}
	require.Equal(t, []string{"id", "a_renamed", "b"}, names, "generated and excluded columns are not merged")
	require.Equal(t, "app.mood", schema.Columns[2].Type)
	require.False(t, schema.Columns[0].Nullable)
	require.Equal(t, []string{"id", "b"}, schema.PrimaryKeyColumns)
	require.Equal(t, "app.t1", schema.TableIdentifier)
	require.Len(t, base.Columns, 2, "the base schema is not modified")

	// no primary key with REPLICA IDENTITY FULL: every column identifies the row
	post.Indexes = nil
	post.ReplicaIdentity = "f"
	schema = DeriveTableSchema(base, post, target)
	require.Equal(t, []string{"id", "a_renamed", "b"}, schema.PrimaryKeyColumns)
	require.True(t, schema.IsReplicaIdentityFull)
}
