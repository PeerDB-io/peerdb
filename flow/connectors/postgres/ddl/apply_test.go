package ddl

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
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

	// REPLICA IDENTITY USING INDEX: the WAL identifies rows by that index, not the primary key
	post.ReplicaIdentity = "i"
	post.Indexes = append(post.Indexes, Index{Name: "t1_a_key", Unique: true, ReplicaIdentity: true, KeyColumns: []string{"a_renamed"}})
	schema = DeriveTableSchema(base, post, target)
	require.Equal(t, []string{"a_renamed"}, schema.PrimaryKeyColumns)
	require.False(t, schema.IsReplicaIdentityFull)

	// REPLICA IDENTITY FULL with a primary key: the primary key
	post.ReplicaIdentity = "f"
	schema = DeriveTableSchema(base, post, target)
	require.Equal(t, []string{"id", "b"}, schema.PrimaryKeyColumns)
	require.True(t, schema.IsReplicaIdentityFull)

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
	// renamed on the source since the mirror started: the mapping keeps its former name
	table := &TableState{
		Schema: "app", Name: "t1_renamed", QName: "app.t1_renamed", Relkind: "r", ReplicaIdentity: "d", Persistence: "p",
		Columns: []Column{{Name: "id", Type: "bigint", Attnum: 1}},
		Indexes: []Index{{OID: 900, Name: "t1_b_idx", Valid: true, Def: "CREATE INDEX t1_b_idx ON app.t1 USING btree (id)"}},
	}
	states := make(objectStates)
	_, err := setState(states, classRelation, 100, table)
	require.NoError(t, err)

	msg := &Message{
		Event: "sql_drop", Tag: "DROP INDEX",
		Dropped: []DroppedObject{{ClassID: "pg_class", ObjectType: "index", ObjID: 900, Original: true}},
	}
	updates, err := prepareMessage(msg, states)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	stored, err := getState[TableState](states, classRelation, 100)
	require.NoError(t, err)
	require.Empty(t, stored.Indexes)

	req := &NormalizeRequest{TableMappings: []*protos.TableMapping{
		{SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "app.t1"},
	}}
	byOID, err := mappingsBySourceOID(req.TableMappings, map[string]*protos.TableSchema{"app.t1": {TableOid: 100}})
	require.NoError(t, err)
	targets, _, err := newDDLTargets(req, withStoredTables(nil, msg, nil, byOID))
	require.NoError(t, err)
	plan, err := PlanMessage(msg, targets)
	require.NoError(t, err)
	require.Equal(t, []string{`DROP INDEX IF EXISTS "app"."t1_b_idx"`}, sqls(plan))
}

// DDL on a partition two levels below a mirrored table reports neither ancestor: the stored states
// connect it to the mirrored table, which is not in the message either.
func TestGrandchildTargetFromStoredState(t *testing.T) {
	const midOID, leafOID OID = 201, 211
	mid := partition(midOID, "Mid", "FOR VALUES FROM (0) TO (10)")
	mid.Relkind = "p"
	leaf := partition(leafOID, "Leaf", "FOR VALUES FROM (0) TO (5)")
	leaf.Parents = []RelRef{{OID: midOID, Schema: "App", Name: "Mid", QName: `"App"."Mid"`}}
	mid.Children = []ChildRef{{OID: leafOID, Schema: "App", Name: "Leaf", Bound: leaf.PartitionBound}}
	root := partitioned(ChildRef{OID: midOID, Schema: "App", Name: "Mid", Bound: mid.PartitionBound})
	states := make(objectStates)
	for oid, state := range map[OID]*TableState{t1OID: root, midOID: mid, leafOID: leaf} {
		_, err := setState(states, classRelation, oid, state)
		require.NoError(t, err)
	}

	post := *leaf
	post.Constraints = []Constraint{{OID: 9, Name: "Leaf_b", Type: "c", Def: "CHECK ((b > 0))", Validated: true, IsLocal: true}}
	msg := &Message{Tag: "ALTER TABLE", Tables: []TableChange{{OID: leafOID, Post: &post}}}
	_, err := prepareMessage(msg, states)
	require.NoError(t, err)
	ancestors, err := storedAncestors(msg, states)
	require.NoError(t, err)
	require.Len(t, msg.Tables, 1, "the partition's parents did not change")
	require.Len(t, ancestors, 2)

	req := &NormalizeRequest{TableMappings: []*protos.TableMapping{
		{SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "dst.T1"},
	}}
	byOID, err := mappingsBySourceOID(req.TableMappings, map[string]*protos.TableSchema{"dst.T1": {TableOid: uint32(t1OID)}})
	require.NoError(t, err)
	planTargets, targets, err := newDDLTargets(req, withStoredTables(nil, msg, ancestors, byOID))
	require.NoError(t, err)
	require.Len(t, targets, 1, "only the mirrored table has a table mapping")
	plan, err := PlanMessage(msg, withDescendants(planTargets, ancestors))
	require.NoError(t, err)
	require.Equal(t, []string{`ALTER TABLE "App"."Leaf" ADD CONSTRAINT "Leaf_b" CHECK ((b > 0))`}, sqls(plan))

	// without the ancestors, the partition is outside the mirror
	plan, err = PlanMessage(msg, planTargets)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
}

// A table schema without the source table's OID cannot be matched to the source's DDL: normalize
// stops instead of skipping the table.
func TestMappingsBySourceOID(t *testing.T) {
	mappings := []*protos.TableMapping{
		{SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "dst.t1"},
		{SourceTableIdentifier: "app.t2", DestinationTableIdentifier: "dst.t2"},
	}
	byOID, err := mappingsBySourceOID(mappings, map[string]*protos.TableSchema{"dst.t1": {TableOid: 7}})
	require.NoError(t, err)
	require.Equal(t, map[OID]*protos.TableMapping{7: mappings[0]}, byOID)

	_, err = mappingsBySourceOID(mappings, map[string]*protos.TableSchema{"dst.t1": {TableOid: 7}, "dst.t2": {}})
	ddlErr, ok := errors.AsType[*exceptions.DDLReplicationError](err)
	require.True(t, ok, "%v", err)
	require.True(t, ddlErr.Blocking)
	require.Equal(t, "app.t2", ddlErr.Object)
}

// execTx is a transaction whose Exec fails with err.
type execTx struct {
	pgx.Tx
	err error
}

func (tx execTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, tx.err
}

// A statement the destination rejects blocks replication and keeps its SQLSTATE; a connection
// failure is returned as is, so the activity retries.
func TestApplyDDLStatementError(t *testing.T) {
	c := &Applier{logger: log.NewStructuredLogger(slog.Default())}
	stmt := Statement{SQL: `ALTER TABLE "app"."t1" ADD COLUMN "c" integer`}

	applied, notice, err := c.applyDDLStatement(t.Context(), execTx{}, stmt)
	require.NoError(t, err)
	require.Nil(t, notice)
	require.True(t, applied)

	rejected := &pgconn.PgError{Code: pgerrcode.UndefinedTable, Message: `relation "app.t1" does not exist`}
	applied, notice, err = c.applyDDLStatement(t.Context(), execTx{err: rejected}, stmt)
	require.False(t, applied)
	require.Nil(t, notice)
	ddlErr, ok := errors.AsType[*exceptions.DDLReplicationError](err)
	require.True(t, ok, "%v", err)
	require.True(t, ddlErr.Blocking)
	require.Equal(t, `failed to apply "ALTER TABLE \"app\".\"t1\" ADD COLUMN \"c\" integer"`, ddlErr.Message)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok)
	require.Equal(t, pgerrcode.UndefinedTable, pgErr.Code)

	applied, _, err = c.applyDDLStatement(t.Context(), execTx{err: pgconn.ErrConnClosed}, stmt)
	require.False(t, applied)
	require.ErrorIs(t, err, pgconn.ErrConnClosed)
	_, ok = errors.AsType[*exceptions.DDLReplicationError](err)
	require.False(t, ok, "%v", err)
}
