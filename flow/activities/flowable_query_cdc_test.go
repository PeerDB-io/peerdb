package activities

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	connmetadata "github.com/PeerDB-io/peerdb/flow/connectors/external_metadata"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func TestQueryCDCPollWaitCron(t *testing.T) {
	hourly, err := common.ParseSyncCron("0 * * * *")
	require.NoError(t, err)
	// interval is ignored under a schedule
	const syncInterval = 10 * time.Second

	t.Run("waits until the next top of the hour", func(t *testing.T) {
		lastAttemptAt := time.Date(2026, time.September, 16, 12, 0, 5, 0, time.UTC)
		now := time.Date(2026, time.September, 16, 12, 20, 0, 0, time.UTC)
		require.Equal(t, 40*time.Minute, queryCDCPollWait(lastAttemptAt, now, now, syncInterval, hourly))
	})

	t.Run("poll that started late still waits for the following fire", func(t *testing.T) {
		// started 12:59:50, so 13:00 is only 10s later but is the fire right after it
		lastAttemptAt := time.Date(2026, time.September, 16, 12, 59, 50, 0, time.UTC)
		now := time.Date(2026, time.September, 16, 12, 59, 59, 0, time.UTC)
		require.Equal(t, time.Second, queryCDCPollWait(lastAttemptAt, now, now, syncInterval, hourly))
	})

	t.Run("missed fires coalesce into one immediate poll", func(t *testing.T) {
		lastAttemptAt := time.Date(2026, time.September, 16, 8, 0, 5, 0, time.UTC)
		now := time.Date(2026, time.September, 16, 12, 20, 0, 0, time.UTC)
		require.Zero(t, queryCDCPollWait(lastAttemptAt, lastAttemptAt, now, syncInterval, hourly))
	})

	t.Run("failed poll retries without waiting for the schedule", func(t *testing.T) {
		lastSyncedAt := time.Date(2026, time.September, 16, 11, 0, 5, 0, time.UTC)
		lastAttemptAt := time.Date(2026, time.September, 16, 12, 0, 5, 0, time.UTC)
		now := time.Date(2026, time.September, 16, 12, 1, 0, 0, time.UTC)
		require.Zero(t, queryCDCPollWait(lastAttemptAt, lastSyncedAt, now, syncInterval, hourly))
	})
}

func TestQueryCDCCatchingUp(t *testing.T) {
	start := time.Date(2026, time.September, 16, 12, 0, 0, 0, time.UTC)
	safeEnd := start.Add(3 * time.Hour)
	cappedEnd := start.Add(2 * time.Hour)

	t.Run("capped poll advanced but still behind safe end", func(t *testing.T) {
		require.True(t, queryCDCCatchingUp(start, cappedEnd, start.Add(time.Hour), safeEnd))
	})

	t.Run("uncapped poll whose max watermark trails safe end", func(t *testing.T) {
		require.False(t, queryCDCCatchingUp(start, safeEnd, start.Add(time.Hour), safeEnd))
	})

	t.Run("cursor reached safe end", func(t *testing.T) {
		require.False(t, queryCDCCatchingUp(start, cappedEnd, safeEnd, safeEnd))
	})

	t.Run("connector advanced past the requested end over an empty range", func(t *testing.T) {
		require.False(t, queryCDCCatchingUp(start, cappedEnd, safeEnd.Add(time.Minute), safeEnd))
	})

	t.Run("no progress is not catching up", func(t *testing.T) {
		require.False(t, queryCDCCatchingUp(start, cappedEnd, start, safeEnd))
		require.False(t, queryCDCCatchingUp(start, cappedEnd, time.Time{}, safeEnd))
	})
}

func TestQueryCDCSyncSchedule(t *testing.T) {
	cfg := func(cronExpr string) *protos.FlowConnectionConfigsCore {
		return &protos.FlowConnectionConfigsCore{
			SourceConnectorConfig: &protos.FlowConnectionConfigsCore_BigqueryCdcConfig{
				BigqueryCdcConfig: &protos.BigqueryCdcConfig{
					QueryCdc: &protos.QueryCdcConfig{SyncCron: cronExpr},
				},
			},
		}
	}

	schedule, err := queryCDCSyncSchedule(cfg(""))
	require.NoError(t, err)
	require.Nil(t, schedule)

	schedule, err = queryCDCSyncSchedule(cfg("0 * * * *"))
	require.NoError(t, err)
	require.NotNil(t, schedule)

	_, err = queryCDCSyncSchedule(cfg("nope"))
	require.Error(t, err)
}

func TestQueryCDCPollWait(t *testing.T) {
	now := time.Date(2026, time.September, 16, 12, 0, 0, 0, time.UTC)
	syncInterval := 24 * time.Hour

	t.Run("first poll is due immediately", func(t *testing.T) {
		require.Zero(t, queryCDCPollWait(time.Time{}, time.Time{}, now, syncInterval, nil))
	})

	t.Run("cadence starts when successful poll started", func(t *testing.T) {
		lastAttemptAt := now.Add(-2 * time.Hour)
		lastSyncedAt := now
		require.Equal(t, 22*time.Hour, queryCDCPollWait(lastAttemptAt, lastSyncedAt, now, syncInterval, nil))
	})

	t.Run("failed or interrupted poll is due immediately", func(t *testing.T) {
		lastSyncedAt := now.Add(-20 * time.Hour)
		lastAttemptAt := now.Add(-time.Hour)
		require.Zero(t, queryCDCPollWait(lastAttemptAt, lastSyncedAt, now, syncInterval, nil))
	})

	t.Run("overdue successful poll is due immediately", func(t *testing.T) {
		lastAttemptAt := now.Add(-25 * time.Hour)
		lastSyncedAt := now.Add(-23 * time.Hour)
		require.Zero(t, queryCDCPollWait(lastAttemptAt, lastSyncedAt, now, syncInterval, nil))
	})

	t.Run("state without attempt is due immediately", func(t *testing.T) {
		require.Zero(t, queryCDCPollWait(time.Time{}, now, now, syncInterval, nil))
	})
}

func TestQueryCDCPollWindow(t *testing.T) {
	checkpoint := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	const safetyLag = time.Minute
	const maxQueryWindow = 24 * time.Hour

	t.Run("caps at max query window", func(t *testing.T) {
		end, ok := queryCDCPollWindow(checkpoint, checkpoint.Add(maxQueryWindow*10), safetyLag, maxQueryWindow)
		require.True(t, ok)
		require.Equal(t, checkpoint.Add(maxQueryWindow), end)
	})

	t.Run("caps at safety lag", func(t *testing.T) {
		now := checkpoint.Add(time.Hour)
		end, ok := queryCDCPollWindow(checkpoint, now, safetyLag, maxQueryWindow)
		require.True(t, ok)
		require.Equal(t, now.Add(-safetyLag), end)
	})

	t.Run("skips while safety lag has not cleared", func(t *testing.T) {
		end, ok := queryCDCPollWindow(checkpoint, checkpoint.Add(safetyLag/2), safetyLag, maxQueryWindow)
		require.False(t, ok)
		require.False(t, end.After(checkpoint))
	})

	t.Run("skips exactly at safety lag boundary", func(t *testing.T) {
		end, ok := queryCDCPollWindow(checkpoint, checkpoint.Add(safetyLag), safetyLag, maxQueryWindow)
		require.False(t, ok)
		require.Equal(t, checkpoint, end)
	})
}

func TestQueryCDCRetryWait(t *testing.T) {
	t.Run("exponential backoff capped at one minute", func(t *testing.T) {
		wait := time.Duration(0)
		want := []time.Duration{
			5 * time.Second,
			10 * time.Second,
			20 * time.Second,
			40 * time.Second,
			time.Minute,
			time.Minute,
		}
		for _, expected := range want {
			wait = queryCDCRetryWait(wait, time.Hour)
			require.Equal(t, expected, wait)
		}
	})

	t.Run("never exceeds normal poll cadence", func(t *testing.T) {
		wait := time.Duration(0)
		for range 5 {
			wait = queryCDCRetryWait(wait, 3*time.Second)
		}
		require.Equal(t, 3*time.Second, wait)
	})

	t.Run("non-positive cadence does not wait", func(t *testing.T) {
		require.Zero(t, queryCDCRetryWait(0, 0))
	})
}

func TestQueryCDCPendingBatches(t *testing.T) {
	for _, tc := range []struct {
		name       string
		synced     int64
		normalized int64
		start      int64
		end        int64
		pending    bool
	}{
		{name: "never synced", synced: 0, normalized: 0, start: 1, end: 0, pending: false},
		{name: "caught up", synced: 7, normalized: 7, start: 8, end: 7, pending: false},
		{name: "one batch behind", synced: 8, normalized: 7, start: 8, end: 8, pending: true},
		{name: "several batches behind", synced: 12, normalized: 7, start: 8, end: 12, pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, end, pending := queryCDCPendingBatches(connmetadata.QueryCDCReplicationState{
				SyncedBatchID: tc.synced, NormalizedBatchID: tc.normalized,
			})
			require.Equal(t, tc.pending, pending)
			require.Equal(t, tc.start, start)
			require.Equal(t, tc.end, end)
		})
	}
}
