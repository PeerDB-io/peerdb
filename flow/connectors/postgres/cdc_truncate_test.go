package connpostgres

import (
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TestProcessTruncateMessage checks which TRUNCATEs on the source become a TruncateRecord: only for mirrors at
// InternalVersion_PostgresTruncate or later, only for mirrored tables of the PG type system, and never one that
// would empty a destination parent table for a partition or child truncated alone.
func TestProcessTruncateMessage(t *testing.T) {
	t.Parallel()
	const otherRelID, qRelID, unmirroredRelID uint32 = 200, 300, 400
	source := func(t *testing.T, version uint32) *PostgresCDCSource {
		t.Helper()
		p := newInheritanceTestCDCSource(t)
		p.internalVersion = version
		p.tableNameSchemaMapping["parent"].System = protos.TypeSystem_PG
		p.srcTableIDNameMapping[otherRelID] = "public.other"
		p.tableNameMapping["public.other"] = model.SourceTableMapping{Name: "other"}
		p.tableNameSchemaMapping["other"] = &protos.TableSchema{TableIdentifier: "public.other", System: protos.TypeSystem_PG}
		p.srcTableIDNameMapping[qRelID] = "public.q"
		p.tableNameMapping["public.q"] = model.SourceTableMapping{Name: "q"}
		p.tableNameSchemaMapping["q"] = &protos.TableSchema{TableIdentifier: "public.q", System: protos.TypeSystem_Q}
		return p
	}
	truncate := func(t *testing.T, p *PostgresCDCSource, relIDs ...uint32) (*model.TruncateRecord[model.RecordItems], error) {
		t.Helper()
		rec, err := processTruncateMessage[model.RecordItems](p, 1, &pglogrepl.TruncateMessage{RelationIDs: relIDs})
		if rec == nil {
			return nil, err
		}
		return rec.(*model.TruncateRecord[model.RecordItems]), err
	}

	t.Run("older mirrors ignore TRUNCATE", func(t *testing.T) {
		t.Parallel()
		rec, err := truncate(t, source(t, shared.InternalVersion_PostgresTruncate-1), inhParentRelID)
		require.NoError(t, err)
		require.Nil(t, rec)
	})

	t.Run("one record for every mirrored PG table the statement truncated", func(t *testing.T) {
		t.Parallel()
		// a CASCADE truncate lists every table it emptied; unmirrored and Q type system tables are left out
		rec, err := truncate(t, source(t, shared.InternalVersion_Latest), inhParentRelID, unmirroredRelID, otherRelID, qRelID)
		require.NoError(t, err)
		require.Equal(t, []string{"parent", "other"}, rec.DestinationTableNames)
		require.Equal(t, []string{"public.parent", "public.other"}, rec.SourceTableNames)
	})

	t.Run("nothing mirrored, no record", func(t *testing.T) {
		t.Parallel()
		rec, err := truncate(t, source(t, shared.InternalVersion_Latest), unmirroredRelID, qRelID)
		require.NoError(t, err)
		require.Nil(t, rec)
	})

	t.Run("a parent truncated with its children truncates the parent once", func(t *testing.T) {
		t.Parallel()
		rec, err := truncate(t, source(t, shared.InternalVersion_Latest), inhParentRelID, inhChildARelID, inhChildBRelID)
		require.NoError(t, err)
		require.Equal(t, []string{"parent"}, rec.DestinationTableNames)
	})

	t.Run("a child truncated alone is an error, not an empty parent", func(t *testing.T) {
		t.Parallel()
		_, err := truncate(t, source(t, shared.InternalVersion_Latest), inhChildARelID)
		require.ErrorContains(t, err, "partition or child of mirrored table public.parent")
	})
}
