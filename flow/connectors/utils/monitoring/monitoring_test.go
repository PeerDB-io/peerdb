//go:build tilt

package monitoring

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

func TestNoQRepPartitionCompletedSince(t *testing.T) {
	ctx := t.Context()
	pool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	require.NoError(t, err)

	runUUID := uuid.NewString()
	mirror := "test_no_partition_completed_" + runUUID
	config := &protos.QRepConfig{FlowJobName: "clone_" + mirror}
	partition := &protos.QRepPartition{PartitionId: uuid.NewString()}
	t.Cleanup(func() {
		// qrep_partitions are deleted through foreign key cascade
		_, err := pool.Exec(context.Background(), `DELETE FROM peerdb_stats.qrep_runs WHERE run_uuid = $1`, runUUID)
		require.NoError(t, err)
	})
	noProgressSince := func(cutoff time.Time) bool {
		stalled, err := NoQRepPartitionCompletedSince(ctx, pool, mirror, cutoff)
		require.NoError(t, err)
		return stalled
	}
	hourAgo := time.Now().Add(-time.Hour)
	require.True(t, noProgressSince(hourAgo))
	require.NoError(t, RecordQRepRun(ctx, pool, config, runUUID, mirror))
	require.NoError(t, RecordQRepPartitions(
		ctx, internal.LoggerFromCtx(ctx), pool, config, runUUID, []*protos.QRepPartition{partition}, mirror))
	require.NoError(t, UpdateStartTimeForPartition(ctx, pool, runUUID, partition, time.Now()))
	require.NoError(t, UpdatePullEndTimeAndRowsForPartition(ctx, pool, runUUID, partition, 10))
	require.True(t, noProgressSince(hourAgo))
	require.NoError(t, UpdateEndTimeAndRowsSyncedForPartition(ctx, pool, 10, runUUID, partition))
	require.False(t, noProgressSince(hourAgo))
	require.True(t, noProgressSince(time.Now().Add(time.Hour)))
}
