//go:build tilt

package clickhouse

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
)

// clickhouse-go v2.52.0 stopped deriving max_execution_time from the context deadline
// (ClickHouse/clickhouse-go#2101); Exec, Query and QueryRow keep the old cap of seconds left + 5.
func TestDeadlineSetsMaxExecutionTime(t *testing.T) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", testutil.ClickHouseTestHost(), testutil.ClickHouseTestPort())},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
	})

	const query = "SELECT toUInt64(getSetting('max_execution_time'))"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	var fromQueryRow uint64
	require.NoError(t, QueryRow(ctx, nopLogger{}, conn, query).Scan(&fromQueryRow))
	require.GreaterOrEqual(t, fromQueryRow, uint64(60))
	require.LessOrEqual(t, fromQueryRow, uint64(65))

	rows, err := Query(ctx, nopLogger{}, conn, query)
	require.NoError(t, err)
	defer rows.Close()
	require.True(t, rows.Next())
	var fromQuery uint64
	require.NoError(t, rows.Scan(&fromQuery))
	require.GreaterOrEqual(t, fromQuery, uint64(60))
	require.LessOrEqual(t, fromQuery, uint64(65))
	require.NoError(t, rows.Err())

	require.NoError(t, Exec(ctx, nopLogger{}, conn,
		"SELECT throwIf(getSetting('max_execution_time') NOT BETWEEN 60 AND 65)"))
}
