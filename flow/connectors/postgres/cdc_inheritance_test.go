package connpostgres

import (
	"fmt"
	"log/slog"
	"runtime"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

const (
	inhParentRelID uint32 = 100
	inhChildARelID uint32 = 101
	inhChildBRelID uint32 = 102
	inhChildCRelID uint32 = 103
)

// newInheritanceTestCDCSource builds a CDC source mirroring public.parent, whose inheritance children
// 101 and 102 are already known from the startup map.
func newInheritanceTestCDCSource(t *testing.T) *PostgresCDCSource {
	t.Helper()
	return &PostgresCDCSource{
		PostgresConnector: &PostgresConnector{
			logger:            log.NewStructuredLogger(slog.Default()),
			typeMap:           pgtype.NewMap(),
			customTypeMapping: map[uint32]pkg_pg.CustomDataType{},
			hushWarnOID:       map[uint32]struct{}{},
		},
		otelManager:           &otel_metrics.OtelManager{},
		srcTableIDNameMapping: map[uint32]string{inhParentRelID: "public.parent"},
		tableNameMapping: map[string]model.SourceTableMapping{
			"public.parent": {Name: "parent", Exclude: map[string]struct{}{}},
		},
		tableNameSchemaMapping: map[string]*protos.TableSchema{
			"parent": {
				TableIdentifier: "public.parent",
				System:          protos.TypeSystem_Q,
				Columns: []*protos.FieldDescription{
					{Name: "id", Type: string(types.QValueKindInt64)},
					{Name: "name", Type: string(types.QValueKindString)},
					{Name: "val", Type: string(types.QValueKindString)},
					{Name: "n", Type: string(types.QValueKindInt32)},
				},
			},
		},
		relationMessageMapping:       model.RelationMessageMapping{},
		childToParentRelIDMapping:    map[uint32]uint32{inhChildARelID: inhParentRelID, inhChildBRelID: inhParentRelID},
		idToRelKindMap:               map[uint32]byte{inhParentRelID: 'r'},
		mirroredRelIDs:               []uint32{inhParentRelID},
		hushWarnUnknownTableDetected: map[uint32]struct{}{},
		addedColumnCache:             map[string]map[string]struct{}{},
	}
}

func relColumn(name string, oid uint32) *pglogrepl.RelationMessageColumn {
	return &pglogrepl.RelationMessageColumn{Name: name, DataType: oid, TypeModifier: -1}
}

// child A has the parent's column order, child B was created standalone and then INHERITed,
// so its text columns are swapped
func childARelation() *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID: inhChildARelID, Namespace: "tenant_a", RelationName: "parent",
		Columns: []*pglogrepl.RelationMessageColumn{
			relColumn("id", pgtype.Int8OID), relColumn("name", pgtype.TextOID),
			relColumn("val", pgtype.TextOID), relColumn("n", pgtype.Int4OID),
		},
		ColumnNum: 4,
	}
}

func childBRelation() *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID: inhChildBRelID, Namespace: "tenant_b", RelationName: "parent",
		Columns: []*pglogrepl.RelationMessageColumn{
			relColumn("id", pgtype.Int8OID), relColumn("val", pgtype.TextOID),
			relColumn("name", pgtype.TextOID), relColumn("n", pgtype.Int4OID),
		},
		ColumnNum: 4,
	}
}

// tuple builds a text-format tuple; nil entries are SQL NULLs
func tuple(values ...*string) *pglogrepl.TupleData {
	columns := make([]*pglogrepl.TupleDataColumn, 0, len(values))
	for _, v := range values {
		if v == nil {
			columns = append(columns, &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull})
		} else {
			columns = append(columns, &pglogrepl.TupleDataColumn{
				DataType: pglogrepl.TupleDataTypeText, Length: uint32(len(*v)), Data: []byte(*v),
			})
		}
	}
	return &pglogrepl.TupleData{ColumnNum: uint16(len(columns)), Columns: columns}
}

func str(v string) *string { return &v }

func requireRow(t *testing.T, items model.RecordItems, id int64, name string, val string, n int32) {
	t.Helper()
	require.Equal(t, types.QValueInt64{Val: id}, items.GetColumnValue("id"))
	require.Equal(t, types.QValueString{Val: name}, items.GetColumnValue("name"))
	require.Equal(t, types.QValueString{Val: val}, items.GetColumnValue("val"))
	require.Equal(t, types.QValueInt32{Val: n}, items.GetColumnValue("n"))
}

func TestInheritanceChildrenDecodeWithOwnLayout(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	ctx := t.Context()
	customTypes := p.customTypeMapping

	// pgoutput announces each child before its first tuple: A first, then B
	relA, relB := childARelation(), childBRelation()
	rec, err := processRelationMessage[model.RecordItems](ctx, p, 1, relA, inhParentRelID)
	require.NoError(t, err)
	require.Nil(t, rec, "child A has no columns beyond the destination schema")
	rec, err = processRelationMessage[model.RecordItems](ctx, p, 2, relB, inhParentRelID)
	require.NoError(t, err)
	require.Nil(t, rec)

	require.Same(t, relA, p.relationMessageMapping[inhChildARelID])
	require.Same(t, relB, p.relationMessageMapping[inhChildBRelID])
	require.NotContains(t, p.relationMessageMapping, inhParentRelID, "children must not overwrite a parent entry")

	// A's tuple arrives after B's RelationMessage was the last one seen
	insertA, err := processInsertMessage(p, 3, &pglogrepl.InsertMessage{
		RelationID: inhChildARelID, Tuple: tuple(str("1"), str("alice"), str("a-val"), str("7")),
	}, qProcessor{}, customTypes)
	require.NoError(t, err)
	ins := insertA.(*model.InsertRecord[model.RecordItems])
	require.Equal(t, "parent", ins.DestinationTableName)
	require.Equal(t, "public.parent", ins.SourceTableName)
	requireRow(t, ins.Items, 1, "alice", "a-val", 7)

	insertB, err := processInsertMessage(p, 4, &pglogrepl.InsertMessage{
		RelationID: inhChildBRelID, Tuple: tuple(str("2"), str("b-val"), str("bob"), str("8")),
	}, qProcessor{}, customTypes)
	require.NoError(t, err)
	requireRow(t, insertB.(*model.InsertRecord[model.RecordItems]).Items, 2, "bob", "b-val", 8)

	// default replica identity: the old tuple only carries the key, other columns are NULL
	updateA, err := processUpdateMessage(p, 5, &pglogrepl.UpdateMessage{
		RelationID:   inhChildARelID,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple:     tuple(str("1"), nil, nil, nil),
		NewTuple:     tuple(str("1"), str("alice2"), str("a-val2"), str("9")),
	}, qProcessor{}, customTypes, map[string]struct{}{})
	require.NoError(t, err)
	upd := updateA.(*model.UpdateRecord[model.RecordItems])
	requireRow(t, upd.NewItems, 1, "alice2", "a-val2", 9)
	require.Equal(t, types.QValueInt64{Val: 1}, upd.OldItems.GetColumnValue("id"))

	// replica identity full on B: the old tuple is in B's layout too
	updateB, err := processUpdateMessage(p, 6, &pglogrepl.UpdateMessage{
		RelationID:   inhChildBRelID,
		OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
		OldTuple:     tuple(str("2"), str("b-val"), str("bob"), str("8")),
		NewTuple:     tuple(str("2"), str("b-val2"), str("bob2"), str("10")),
	}, qProcessor{}, customTypes, map[string]struct{}{})
	require.NoError(t, err)
	updB := updateB.(*model.UpdateRecord[model.RecordItems])
	requireRow(t, updB.NewItems, 2, "bob2", "b-val2", 10)
	require.Equal(t, types.QValueString{Val: "bob"}, updB.OldItems.GetColumnValue("name"))

	deleteB, err := processDeleteMessage(p, 7, &pglogrepl.DeleteMessage{
		RelationID:   inhChildBRelID,
		OldTupleType: pglogrepl.DeleteMessageTupleTypeOld,
		OldTuple:     tuple(str("2"), str("b-val2"), str("bob2"), str("10")),
	}, qProcessor{}, customTypes)
	require.NoError(t, err)
	requireRow(t, deleteB.(*model.DeleteRecord[model.RecordItems]).Items, 2, "bob2", "b-val2", 10)
}

func TestInheritanceSharedLayouts(t *testing.T) {
	t.Parallel()
	for _, replicateDDL := range []bool{false, true} {
		t.Run(fmt.Sprintf("replicateDDL=%t", replicateDDL), func(t *testing.T) {
			p := newInheritanceTestCDCSource(t)
			p.replicateDDL = replicateDDL
			store := func(rel *pglogrepl.RelationMessage) {
				t.Helper()
				rec, err := processRelationMessage[model.RecordItems](t.Context(), p, 1, rel, inhParentRelID)
				require.NoError(t, err)
				require.Nil(t, rec)
				require.Same(t, rel, p.relationMessageMapping[rel.RelationID])
			}
			a, b := childARelation(), childARelation()
			b.RelationID, b.Namespace = inhChildBRelID, "MixedCase"
			store(a)
			store(b)
			require.Same(t, &a.Columns[0], &b.Columns[0])
			require.Equal(t, "MixedCase", b.Namespace)

			// A changes order. B must keep its old layout until pgoutput announces B again.
			changed := childBRelation()
			changed.RelationID = inhChildARelID
			store(changed)
			require.Equal(t, "val", p.relationMessageMapping[inhChildARelID].Columns[1].Name)
			require.Equal(t, "name", p.relationMessageMapping[inhChildBRelID].Columns[1].Name)
			store(childBRelation())
			require.Same(t, &changed.Columns[0], &p.relationMessageMapping[inhChildBRelID].Columns[0])
		})
	}
}

func TestInheritanceLayoutConvergence(t *testing.T) {
	t.Parallel()
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("firstRepresentativeChanges=%t", first), func(t *testing.T) {
			p := newInheritanceTestCDCSource(t)
			a, b := childARelation(), childBRelation()
			p.storeRelationMessage(a, inhParentRelID)
			p.storeRelationMessage(b, inhParentRelID)

			// One sibling changes order to match the other after DDL.
			changed, other := childBRelation(), b
			if !first {
				changed, other = childARelation(), a
				changed.RelationID = inhChildBRelID
			} else {
				changed.RelationID = inhChildARelID
			}
			p.storeRelationMessage(changed, inhParentRelID)
			require.Same(t, &other.Columns[0], &changed.Columns[0])
			require.Equal(t, []uint32{other.RelationID}, p.layoutRepresentatives[inhParentRelID])
		})
	}
}

func TestInheritanceLayoutMissingRepresentative(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	p.storeRelationMessage(childARelation(), inhParentRelID)
	p.relationMessageMapping = make(model.RelationMessageMapping)
	p.storeRelationMessage(childBRelation(), inhParentRelID)
	require.Equal(t, []uint32{inhChildBRelID}, p.layoutRepresentatives[inhParentRelID])
}

func TestInheritanceLayoutRequiresExactMatch(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	a := childARelation()
	p.storeRelationMessage(a, inhParentRelID)
	for _, change := range []func(*pglogrepl.RelationMessageColumn){
		func(c *pglogrepl.RelationMessageColumn) { c.Flags = 1 },
		func(c *pglogrepl.RelationMessageColumn) { c.Name = "ID" },
		func(c *pglogrepl.RelationMessageColumn) { c.DataType = pgtype.Int4OID },
		func(c *pglogrepl.RelationMessageColumn) { c.TypeModifier = 42 },
	} {
		b := childARelation()
		b.RelationID = inhChildBRelID
		change(b.Columns[0])
		want := *b.Columns[0]
		p.storeRelationMessage(b, inhParentRelID)
		require.Equal(t, want, *b.Columns[0])
		require.NotSame(t, &a.Columns[0], &b.Columns[0])
	}
	require.Equal(t, []uint32{inhChildARelID, inhChildBRelID}, p.layoutRepresentatives[inhParentRelID])
}

func TestInheritanceLayoutLimit(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	for i := range maxLayoutsPerParent + 1 {
		rel := childARelation()
		rel.RelationID += uint32(i)
		rel.Columns[3].TypeModifier = int32(i)
		p.storeRelationMessage(rel, inhParentRelID)
		require.Equal(t, int32(i), p.relationMessageMapping[rel.RelationID].Columns[3].TypeModifier)
	}
	require.Len(t, p.layoutRepresentatives[inhParentRelID], maxLayoutsPerParent)
	require.Len(t, p.relationMessageMapping, maxLayoutsPerParent+1)

	// A full index still shares a matching layout.
	match := childARelation()
	match.RelationID += maxLayoutsPerParent + 1
	match.Columns[3].TypeModifier = 0
	p.storeRelationMessage(match, inhParentRelID)
	require.Same(t, &p.relationMessageMapping[inhChildARelID].Columns[0], &match.Columns[0])
}

func BenchmarkInheritanceRelationLayouts(b *testing.B) {
	const children, width = 10000, 39
	for _, orders := range []int{1, width} {
		for _, share := range []bool{false, true} {
			b.Run(fmt.Sprintf("orders=%d/share=%t", orders, share), func(b *testing.B) {
				b.ReportAllocs()
				var retainedBytes, retainedObjects float64
				for b.Loop() {
					runtime.GC()
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					p := &PostgresCDCSource{
						PostgresConnector:      &PostgresConnector{},
						relationMessageMapping: make(model.RelationMessageMapping, children),
					}
					for i := range children {
						rel := &pglogrepl.RelationMessage{
							RelationID: uint32(i + 1000), Namespace: fmt.Sprintf("child_%05d", i), RelationName: "parent",
							ColumnNum: width, Columns: make([]*pglogrepl.RelationMessageColumn, width),
						}
						for j := range width {
							rel.Columns[j] = relColumn(fmt.Sprintf("column_%03d", (j+i%orders)%width), pgtype.TextOID)
						}
						if share {
							p.storeRelationMessage(rel, inhParentRelID)
						} else {
							p.relationMessageMapping[rel.RelationID] = rel
						}
					}
					runtime.GC()
					runtime.ReadMemStats(&after)
					runtime.KeepAlive(p)
					retainedBytes += float64(after.HeapAlloc) - float64(before.HeapAlloc)
					retainedObjects += float64(after.HeapObjects) - float64(before.HeapObjects)
				}
				b.ReportMetric(retainedBytes/float64(b.N)/children, "retained-B/rel")
				b.ReportMetric(retainedObjects/float64(b.N)/children, "retained-objs/rel")
			})
		}
	}
}

func TestInheritanceChildWithoutRelationMessageIsRejected(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	_, err := processRelationMessage[model.RecordItems](t.Context(), p, 1, childARelation(), inhParentRelID)
	require.NoError(t, err)

	// B is a known child whose RelationMessage was never seen: decoding it with A's layout is never an option
	_, err = processInsertMessage(p, 2, &pglogrepl.InsertMessage{
		RelationID: inhChildBRelID, Tuple: tuple(str("2"), str("b-val"), str("bob"), str("8")),
	}, qProcessor{}, p.customTypeMapping)
	require.ErrorContains(t, err, "unknown relation id 102 (mapped to 100)")
}

func TestProcessTupleRejectsColumnCountMismatch(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	rel := childARelation()
	mapping := p.tableNameMapping["public.parent"]

	_, _, err := processTuple(qProcessor{}, p, tuple(str("1"), str("x"), str("y")), rel, mapping, nil, "", model.BaseRecord{})
	require.ErrorContains(t, err, "column-count mismatch")
	require.ErrorContains(t, err, "3 != 4")

	longTuple := tuple(str("1"), str("x"), str("y"), str("2"), str("z"))
	_, _, err = processTuple(qProcessor{}, p, longTuple, rel, mapping, nil, "", model.BaseRecord{})
	require.ErrorContains(t, err, "5 != 4")

	items, _, err := processTuple(qProcessor{}, p, nil, rel, mapping, nil, "", model.BaseRecord{})
	require.NoError(t, err)
	require.Equal(t, 0, items.Len())
}

func TestInheritanceChildDDLsAreDeduped(t *testing.T) {
	t.Parallel()
	p := newInheritanceTestCDCSource(t)
	p.otelManager.Metrics.ColumnTypeChangesCounter = noop.Int64Counter{}

	// `new` is already cached
	p.addedColumnCache["public.parent"] = map[string]struct{}{"new": {}}
	withAddedCol := func(rel *pglogrepl.RelationMessage) *pglogrepl.RelationMessage {
		rel.Columns = append(rel.Columns, relColumn("new", pgtype.TextOID))
		rel.ColumnNum = uint16(len(rel.Columns))
		return rel
	}
	relA, relB := withAddedCol(childARelation()), withAddedCol(childBRelation())

	// each child's ADD COLUMN DDL for `new` is deduped
	rec, err := processRelationMessage[model.RecordItems](t.Context(), p, 1, relA, inhParentRelID)
	require.NoError(t, err)
	require.Nil(t, rec)
	rec, err = processRelationMessage[model.RecordItems](t.Context(), p, 2, relB, inhParentRelID)
	require.NoError(t, err)
	require.Nil(t, rec)

	// a deduped delta must still store each child's relation message, as its tuples are decoded with that layout
	require.Same(t, relA, p.relationMessageMapping[inhChildARelID])
	require.Same(t, relB, p.relationMessageMapping[inhChildBRelID])
}

func TestSourceSchemaFromInheritanceChild(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		fromChild     bool
		parentRelKind byte
		expected      string
	}{
		"off => the root schema":                    {fromChild: false, parentRelKind: 'r', expected: "public"},
		"on => the child schema":                    {fromChild: true, parentRelKind: 'r', expected: "tenant_a"},
		"on + partitioned table => the root schema": {fromChild: true, parentRelKind: 'p', expected: "public"},
	} {
		t.Run(name, func(t *testing.T) {
			p := newInheritanceTestCDCSource(t)
			p.schemaNameForRelID = map[uint32]string{}
			p.handleInheritanceForNonPartitionedTables = true
			p.sourceSchemaFromInheritanceChild = tc.fromChild
			p.idToRelKindMap[inhParentRelID] = tc.parentRelKind

			_, err := processRelationMessage[model.RecordItems](t.Context(), p, 1, childARelation(), inhParentRelID)
			require.NoError(t, err)
			insert, err := processInsertMessage(p, 2, &pglogrepl.InsertMessage{
				RelationID: inhChildARelID, Tuple: tuple(str("1"), str("alice"), str("a-val"), str("7")),
			}, qProcessor{}, p.customTypeMapping)
			require.NoError(t, err)
			require.Equal(t, types.QValueString{Val: tc.expected},
				insert.(*model.InsertRecord[model.RecordItems]).Items.GetColumnValue(sourceSchemaColumnName))
		})
	}
}
