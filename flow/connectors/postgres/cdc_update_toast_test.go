package connpostgres

import (
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// TestUpdateUnchangedToastBackfill guards that only a full old tuple backfills an unchanged TOAST column:
// a key-only old tuple (an update that changes the primary key) has null there, not the value.
func TestUpdateUnchangedToastBackfill(t *testing.T) {
	t.Parallel()
	unchangedToast := &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}

	update := func(t *testing.T, oldTupleType uint8, oldTuple *pglogrepl.TupleData) *model.UpdateRecord[model.RecordItems] {
		t.Helper()
		p := newInheritanceTestCDCSource(t)
		rel := childARelation()
		rel.RelationID = inhParentRelID
		p.relationMessageMapping[inhParentRelID] = rel

		newTuple := tuple(str("2"), str("bob"), nil, str("8"))
		newTuple.Columns[2] = unchangedToast // val
		rec, err := processUpdateMessage(p, 1, &pglogrepl.UpdateMessage{
			RelationID: inhParentRelID, OldTupleType: oldTupleType, OldTuple: oldTuple, NewTuple: newTuple,
		}, qProcessor{}, p.customTypeMapping, map[string]struct{}{})
		require.NoError(t, err)
		return rec.(*model.UpdateRecord[model.RecordItems])
	}

	t.Run("key change keeps the column unchanged", func(t *testing.T) {
		t.Parallel()
		upd := update(t, pglogrepl.UpdateMessageTupleTypeKey, tuple(str("1"), nil, nil, nil))
		_, err := upd.NewItems.GetValueByColName("val")
		require.Error(t, err, "val must not be backfilled with the key-only old tuple's null")
		require.Contains(t, upd.UnchangedToastColumns, "val")
	})

	t.Run("replica identity full backfills from the old tuple", func(t *testing.T) {
		t.Parallel()
		upd := update(t, pglogrepl.UpdateMessageTupleTypeOld, tuple(str("2"), str("bob"), str("big"), str("8")))
		require.Equal(t, types.QValueString{Val: "big"}, upd.NewItems.GetColumnValue("val"))
		require.NotContains(t, upd.UnchangedToastColumns, "val")
	})
}
