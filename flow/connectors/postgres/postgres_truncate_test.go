package connpostgres

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TestTruncateRows checks what sync writes for a source TRUNCATE: nothing for mirrors from before TRUNCATE was
// applied, else one raw row per table with the same timestamp, and an error for a TRUNCATE of only a child.
func TestTruncateRows(t *testing.T) {
	t.Parallel()
	both := &model.TruncateRecord[model.RecordItems]{DestinationTableNames: []string{"public.a", "public.b"}}

	t.Run("older mirrors ignore TRUNCATE", func(t *testing.T) {
		t.Parallel()
		rows, err := truncateRows(shared.InternalVersion_PostgresTruncate-1, 7, both)
		require.NoError(t, err)
		require.Empty(t, rows)
	})

	t.Run("one row per table, truncated together", func(t *testing.T) {
		t.Parallel()
		rows, err := truncateRows(shared.InternalVersion_Latest, 7, both)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		for i, table := range both.DestinationTableNames {
			// _peerdb_uid, _peerdb_timestamp, table, data, record type, match data, batch, unchanged toast
			require.Equal(t, []any{rows[i][0], rows[0][1], table, "{}", truncateRecordType, "{}", int64(7), ""}, rows[i])
		}
	})

	t.Run("a TRUNCATE of only a child is an error", func(t *testing.T) {
		t.Parallel()
		_, err := truncateRows(shared.InternalVersion_Latest, 7,
			&model.TruncateRecord[model.RecordItems]{ChildOnlyDestinationTableNames: []string{"public.parent"}})
		require.ErrorContains(t, err, "partition or inheritance child of public.parent")
	})
}
