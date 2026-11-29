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

// A DROP INDEX names no table: its table change comes from the stored state, and the table is
// still a target although the puller saw no mirrored relid in the message.
func TestDropIndexFromStoredState(t *testing.T) {
	table := &TableState{
		Schema: "app", Name: "t1", QName: "app.t1", Relkind: "r", ReplicaIdentity: "d", Persistence: "p",
		Columns: []Column{{Name: "id", Type: "bigint", Attnum: 1}},
		Indexes: []Index{{OID: 900, Name: "t1_b_idx", Valid: true, Def: "CREATE INDEX t1_b_idx ON app.t1 USING btree (id)"}},
	}
	states := make(objectStates)
	_, err := states.setTable(100, table)
	require.NoError(t, err)

	msg := &Message{
		Event: "sql_drop", Tag: "DROP INDEX",
		Dropped: []DroppedObject{{ClassID: "pg_class", ObjectType: "index", ObjID: 900, Original: true}},
	}
	updates, err := prepareMessage(msg, states)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	stored, err := states.table(100)
	require.NoError(t, err)
	require.Empty(t, stored.Indexes)

	req := &NormalizeRequest{TableMappings: []*protos.TableMapping{
		{SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "app.t1"},
	}}
	resolver, _, err := newDDLTargets(req, withStoredTables(nil, msg))
	require.NoError(t, err)
	plan, err := PlanMessage(msg, resolver)
	require.NoError(t, err)
	require.Len(t, plan.Statements, 1, "%+v", plan.Statements)
	require.Contains(t, plan.Statements[0].SQL, "DROP INDEX")
}
