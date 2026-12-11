package connpostgres

import (
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
)

// TestProcessTruncateMessage checks what the source reports for a TRUNCATE: nothing unless the destination is
// Postgres, else the destination tables of the mirrored tables it emptied, and separately the parents of which it
// emptied only a partition or child.
func TestProcessTruncateMessage(t *testing.T) {
	t.Parallel()
	const otherRelID, unmirroredRelID uint32 = 200, 400
	source := func(t *testing.T, destination protos.DBType) *PostgresCDCSource {
		t.Helper()
		p := newInheritanceTestCDCSource(t)
		p.cdcDestinationType = destination
		p.srcTableIDNameMapping[otherRelID] = "public.other"
		p.tableNameMapping["public.other"] = model.SourceTableMapping{Name: "other"}
		return p
	}
	truncate := func(t *testing.T, p *PostgresCDCSource, relIDs ...uint32) *model.TruncateRecord[model.RecordItems] {
		t.Helper()
		rec := processTruncateMessage[model.RecordItems](p, 1, &pglogrepl.TruncateMessage{RelationIDs: relIDs})
		if rec == nil {
			return nil
		}
		return rec.(*model.TruncateRecord[model.RecordItems])
	}

	t.Run("ignored unless the destination is Postgres", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, truncate(t, source(t, protos.DBType_CLICKHOUSE), inhParentRelID))
	})

	t.Run("one record for every mirrored table the statement truncated", func(t *testing.T) {
		t.Parallel()
		// a CASCADE truncate lists every table it emptied, mirrored or not
		rec := truncate(t, source(t, protos.DBType_POSTGRES), inhParentRelID, unmirroredRelID, otherRelID)
		require.Equal(t, []string{"parent", "other"}, rec.DestinationTableNames)
		require.Empty(t, rec.ChildOnlyDestinationTableNames)
	})

	t.Run("nothing mirrored, no record", func(t *testing.T) {
		t.Parallel()
		require.Nil(t, truncate(t, source(t, protos.DBType_POSTGRES), unmirroredRelID))
	})

	t.Run("a parent truncated with its children is the parent alone", func(t *testing.T) {
		t.Parallel()
		rec := truncate(t, source(t, protos.DBType_POSTGRES), inhParentRelID, inhChildARelID, inhChildBRelID)
		require.Equal(t, []string{"parent"}, rec.DestinationTableNames)
		require.Empty(t, rec.ChildOnlyDestinationTableNames)
	})

	t.Run("a child truncated without its parent is reported as such", func(t *testing.T) {
		t.Parallel()
		rec := truncate(t, source(t, protos.DBType_POSTGRES), inhChildARelID)
		require.Empty(t, rec.DestinationTableNames)
		require.Equal(t, []string{"parent"}, rec.ChildOnlyDestinationTableNames)
	})
}
