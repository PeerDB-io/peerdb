package activities

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/log"
	"golang.org/x/sync/errgroup"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connmetadata "github.com/PeerDB-io/peerdb/flow/connectors/external_metadata"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// syncFlowQueryCDC replaces pullAndSync/normalizeLoop for the query-based CDC
// path: each source table gets its own sync loop (pull + stage-to-S3) and its
// own normalize loop (staged batches -> final table), coupled only by that
// table's own synced/normalized batch counters. A lagging or failing table
// never blocks its siblings, and a slow normalize backpressures only that
// table's own sync loop. There is no shared batch/backpressure state across
// tables at all, beyond the two semaphores bounding how many tables may
// pull+sync and normalize concurrently.
func (a *FlowableActivity) syncFlowQueryCDC(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	options *protos.SyncFlowOptions,
	srcConn connectors.QueryCDCPullConnector,
	shutDown *atomic.Bool,
) error {
	flowName := config.FlowJobName
	logger := internal.LoggerFromCtx(ctx)
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, a.CatalogPool)

	var totalRecordsSynced atomic.Int64
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return fmt.Sprintf("query-based CDC: %d tables, totalRecordsSynced:%d",
			len(options.TableMappings), totalRecordsSynced.Load())
	})
	defer shutdown()

	if err := srcConn.ConnectionActive(ctx); err != nil {
		return a.Alerter.LogFlowError(ctx, flowName, fmt.Errorf("connection to source down: %w", err))
	}

	idleTimeout := cdcIdleTimeout(int(options.IdleTimeoutSeconds))
	channelBufferSize, err := internal.PeerDBCDCChannelBufferSize(ctx, config.Env)
	if err != nil {
		return fmt.Errorf("failed to get CDC channel buffer size: %w", err)
	}
	queryCDCSafetyLag, queryCDCMaxQueryWindow, err := queryCDCPollDurations(ctx, config)
	if err != nil {
		return err
	}

	syncSchedule, err := queryCDCSyncSchedule(config)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, flowName, err)
	}

	pullSyncParallelism, err := queryCDCPullSyncParallelism(ctx, config)
	if err != nil {
		return err
	}
	// Bounds concurrent pull+sync work only; normalize is bounded separately by
	// normSem below, so a stalled destination can't be starved by pull work and
	// vice versa.
	var pullSyncSem chan struct{}
	if pullSyncParallelism > 0 {
		pullSyncSem = make(chan struct{}, pullSyncParallelism)
	}

	normParallelism, err := internal.PeerDBQueryCDCNormalizeParallelism(ctx, config.Env)
	if err != nil {
		return fmt.Errorf("failed to get CDC table normalize parallelism: %w", err)
	}
	// Bounds concurrent normalize work to ensure we don't overload the destination
	// Especially when normalize needs to catch up after a downtime
	var normSem chan struct{}
	if normParallelism > 0 {
		normSem = make(chan struct{}, normParallelism)
	}

	normBufferHours, err := internal.PeerDBNormalizeBufferHours(ctx, config.Env)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, flowName, err)
	}
	// Same approximation pullAndSyncCore uses: normBufferHours worth of
	// poll-cadence polls, at least 2 so a table's own sync can run
	// ahead of its own normalize by a couple of batches under steady state.
	pollCadence := idleTimeout
	if syncSchedule != nil {
		firstFire := syncSchedule.Next(time.Now())
		pollCadence = syncSchedule.Next(firstFire).Sub(firstFire)
	}
	normBufferSize := normBufferHours * 3600 / int64(pollCadence.Seconds())
	normBufferSize = max(normBufferSize, 2)

	sourceTables := make([]string, 0, len(options.TableMappings))
	for _, tm := range options.TableMappings {
		sourceTables = append(sourceTables, tm.SourceTableIdentifier)
	}
	// Prune removed mirror tables, otherwise the old state might be used if they are re-added later
	if err := pgMetadata.PruneQueryCDCReplicationState(ctx, flowName, sourceTables); err != nil {
		return a.Alerter.LogFlowError(ctx, flowName, err)
	}

	tableNameSchemaMapping, err := a.getTableNameSchemaMapping(ctx, flowName)
	if err != nil {
		return err
	}

	// Load all saved batch IDs before starting any workers. If a read fails,
	// we can return without leaving workers running for earlier tables.
	progressByTable := make([]*syncNormalizeProgress, len(options.TableMappings))
	for i, tableMapping := range options.TableMappings {
		state, err := pgMetadata.GetQueryCDCReplicationState(ctx, flowName, tableMapping.SourceTableIdentifier)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, flowName, err)
		}
		progressByTable[i] = newSyncNormalizeProgress(state.SyncedBatchID, state.NormalizedBatchID)
	}

	group, groupCtx := errgroup.WithContext(ctx)
	for i, tableMapping := range options.TableMappings {
		progress := progressByTable[i]
		group.Go(func() error {
			return a.queryCDCNormalizeLoop(groupCtx, config, tableMapping, tableNameSchemaMapping,
				normSem, progress)
		})
		group.Go(func() error {
			return a.queryCDCPullSyncLoop(groupCtx, config, srcConn, pgMetadata, tableMapping, tableNameSchemaMapping,
				channelBufferSize, idleTimeout, syncSchedule, queryCDCSafetyLag, queryCDCMaxQueryWindow, normBufferSize,
				pullSyncSem, &totalRecordsSynced, progress)
		})
	}

	if err := group.Wait(); err != nil {
		// mirrors syncFlowSharedStream: a worker shutdown cancels ctx ourselves, so the
		// resulting context.Canceled is expected teardown rather than an activity failure
		if shutDown.Load() {
			logger.Info("isolated CDC SyncFlow shutdown")
			return nil
		}
		// errgroup cancels groupCtx, not ctx, on a table error, so ctx being done here
		// means an outside cancel rather than a replication failure
		if ctx.Err() != nil {
			logger.Info("isolated CDC SyncFlow canceled", slog.Any("error", ctx.Err()))
			return ctx.Err()
		}
		logger.Error("isolated CDC SyncFlow failed", slog.Any("error", err))
		return err
	}
	return nil
}

func queryCDCPullSyncParallelism(ctx context.Context, config *protos.FlowConnectionConfigsCore) (int, error) {
	var err error
	pullSyncParallelism := int(config.GetBigqueryCdcConfig().GetQueryCdc().GetPullSyncParallelism())
	if pullSyncParallelism > 0 {
		return pullSyncParallelism, nil
	}
	// fallback to deprecated field
	pullSyncParallelism = int(config.GetQueryCdcPullSyncParallelism()) //nolint:staticcheck // Preserve configs written before QueryCdcConfig.
	if pullSyncParallelism > 0 {
		return pullSyncParallelism, nil
	}

	// fallback to dynamic config env
	pullSyncParallelism, err = internal.PeerDBQueryCDCPullSyncParallelism(ctx, config.Env)
	if err != nil {
		return 0, fmt.Errorf("failed to get CDC table pull-sync parallelism: %w", err)
	}

	return pullSyncParallelism, nil
}

// queryCDCSyncSchedule returns the cron schedule polls should follow, or nil
// when the mirror polls on a fixed sync interval instead.
func queryCDCSyncSchedule(config *protos.FlowConnectionConfigsCore) (cron.Schedule, error) {
	expr := config.GetBigqueryCdcConfig().GetQueryCdc().GetSyncCron()
	if expr == "" {
		return nil, nil
	}
	schedule, err := common.ParseSyncCron(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid query-based CDC sync cron %q: %w", expr, err)
	}
	return schedule, nil
}

func queryCDCPollDurations(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
) (time.Duration, time.Duration, error) {
	queryCdcConfig := config.GetBigqueryCdcConfig().GetQueryCdc()
	safetyLag := time.Duration(queryCdcConfig.GetSafetyLagSeconds()) * time.Second
	if safetyLag <= 0 {
		var err error
		safetyLag, err = internal.PeerDBQueryCDCSafetyLag(ctx, config.Env)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to get query-based CDC safety lag: %w", err)
		}
	}

	maxQueryWindow := time.Duration(queryCdcConfig.GetMaxQueryWindowSeconds()) * time.Second
	if maxQueryWindow <= 0 {
		var err error
		maxQueryWindow, err = internal.PeerDBQueryCDCMaxQueryWindow(ctx, config.Env)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to get query-based CDC max query window: %w", err)
		}
	}

	return safetyLag, maxQueryWindow, nil
}

// queryCDCPollWindow computes the next bounded source-time window. A false
// return means the safety lag has not moved past the table's checkpoint yet.
func queryCDCPollWindow(
	checkpoint, now time.Time, safetyLag, maxQueryWindow time.Duration,
) (time.Time, bool) {
	end := checkpoint.Add(maxQueryWindow)
	if safeEnd := now.Add(-safetyLag); safeEnd.Before(end) {
		end = safeEnd
	}
	return end, end.After(checkpoint)
}

// queryCDCCatchingUp reports whether a successful poll advanced the checkpoint
// but left it behind the safe end that was in effect when the poll started
func queryCDCCatchingUp(start, end, nextCursor, safeEnd time.Time) bool {
	return end.Before(safeEnd) && nextCursor.After(start) && nextCursor.Before(safeEnd)
}

// queryCDCPollWait mirrors bigquery/cdc.go's checkpoint.nextPollWait,
// generalized to the activity level: a table is due once syncInterval has
// passed since its last successful poll started, or, when a cron schedule is
// set, once the schedule has fired since then. LastSyncedAt distinguishes a
// completed attempt from a newer failed or interrupted one, which is due now.
func queryCDCPollWait(
	lastAttemptAt time.Time, lastSyncedAt time.Time, now time.Time,
	syncInterval time.Duration, schedule cron.Schedule,
) time.Duration {
	if lastAttemptAt.IsZero() || lastSyncedAt.IsZero() {
		return 0
	}
	// lastAttemptAt > lastSyncedAt means that the last attempt has failed
	// so, we don't need to wait before retry
	if lastAttemptAt.After(lastSyncedAt) {
		return 0
	}
	// success case, lastAttemptAt <= lastSyncedAt
	// so the next poll is at lastAttemptAt + syncInterval
	nextPollAt := lastAttemptAt.Add(syncInterval)
	if schedule != nil {
		// the first fire after the last attempt started: fires missed since then
		// coalesce into a single immediate poll
		nextPollAt = schedule.Next(lastAttemptAt)
	}
	if !nextPollAt.After(now) {
		return 0
	}
	return nextPollAt.Sub(now)
}

const (
	queryCDCRetryInitialWait = 5 * time.Second
	queryCDCRetryMaxWait     = time.Minute
)

// queryCDCRetryWait returns a capped exponential backoff for consecutive poll
// failures. Never back off longer than the normal poll cadence: short-cadence
// mirrors should not retry more slowly on errors than they did previously.
func queryCDCRetryWait(previousWait time.Duration, syncInterval time.Duration) time.Duration {
	maxWait := min(queryCDCRetryMaxWait, syncInterval)
	if maxWait <= 0 {
		return 0
	}
	if previousWait <= 0 {
		return min(queryCDCRetryInitialWait, maxWait)
	}
	return min(previousWait*2, maxWait)
}

func waitOrDone(ctx context.Context, wait time.Duration) error {
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// acquire blocks until sem has room (a nil sem, meaning unlimited, never
// blocks) or ctx is done, returning a release func to call when done. It's a
// no-op once ctx is already done, since nothing was acquired.
func acquire(ctx context.Context, sem chan struct{}, logger log.Logger, name string) (func(), error) {
	if sem == nil {
		return func() {}, nil
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	default:
	}

	logger.Info("[cdc] waiting for a slot", slog.String("semaphore", name), slog.Int("parallelism", cap(sem)))
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}
}

// queryCDCPullSyncLoop pulls and stages (but does not normalize) one
// source table's records until ctx is done. Backpressures itself, without
// affecting any other table, once this table's own sync/normalize gap
// reaches normBufferSize. A poll failure is alerted once per new lagging
// episode and retried with a capped exponential backoff instead of waiting
// for the normal poll cadence again.
func (a *FlowableActivity) queryCDCPullSyncLoop(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	srcConn connectors.QueryCDCPullConnector,
	pgMetadata *connmetadata.PostgresMetadata,
	tableMapping *protos.TableMapping,
	tableNameSchemaMapping map[string]*protos.TableSchema,
	channelBufferSize int,
	syncInterval time.Duration,
	syncSchedule cron.Schedule,
	queryCDCSafetyLag time.Duration,
	queryCDCMaxQueryWindow time.Duration,
	normBufferSize int64,
	pullSyncSem chan struct{},
	totalRecordsSynced *atomic.Int64,
	progress *syncNormalizeProgress,
) error {
	flowName := config.FlowJobName
	sourceTable := tableMapping.SourceTableIdentifier
	destTable := tableMapping.DestinationTableIdentifier
	sourceTableMapping := model.NewSourceTableMapping(destTable, tableMapping.Exclude)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("table", sourceTable))

	// A cron schedule has no fixed interval to cap the retry backoff with.
	retryCadence := syncInterval
	if syncSchedule != nil {
		retryCadence = queryCDCRetryMaxWait
	}

	wasLagging := false
	var retryWait time.Duration
	// Set when the last poll advanced the checkpoint but it still trails the safe
	// end (e.g. queryCDCMaxQueryWindow cut the poll short). Under a cron schedule,
	// waiting for the next fire would leave the checkpoint lagging for good, so
	// keep polling until caught up.
	catchingUp := false
	for ctx.Err() == nil {
		if progress.SyncedBatchID()-progress.NormalizedBatchID() >= normBufferSize {
			logger.Warn("query-based CDC table waiting on its own normalize backpressure",
				slog.Int64("syncedBatchID", progress.SyncedBatchID()),
				slog.Int64("normalizedBatchID", progress.NormalizedBatchID()), slog.Int64("normBufferSize", normBufferSize))
		}
		if err := progress.WaitForNormalizeCatchup(ctx, normBufferSize); err != nil {
			return err
		}
		state, err := pgMetadata.GetQueryCDCReplicationState(ctx, flowName, sourceTable)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, flowName, err)
		}

		if wait := queryCDCPollWait(
			state.LastAttemptAt, state.LastSyncedAt, time.Now(), syncInterval, syncSchedule,
		); wait > 0 && !catchingUp {
			logger.Info("[cdc] waiting before next poll", slog.String("wait", wait.String()))
			if err := waitOrDone(ctx, wait); err != nil {
				return err
			}
			continue
		}

		nextBatchID := state.SyncedBatchID + 1
		stream := model.NewCDCStream[model.RecordItems](channelBufferSize)
		var pullResult model.PullTableRecordsResult
		var rowCounts *model.RecordTypeCounts
		pollSkipped := false
		// start, requested end and safe end of this poll, compared with the cursor the
		// connector returns: it may advance past the requested end when nothing was found there
		var pollStart, pollEnd, pollSafeEnd time.Time
		var safetyLagWait time.Duration
		pollErr, fatalErr := func() (error, error) {
			// bounded parallelism: only pull+sync for up to parallelism tables at once
			release, err := acquire(ctx, pullSyncSem, logger, "pull-sync")
			if err != nil {
				return err, nil
			}
			defer release()

			now, err := srcConn.CurrentSourceTime(ctx)
			if err != nil {
				return fmt.Errorf("failed to get query CDC source time: %w", err), nil
			}
			start, err := model.DecodeQueryCDCCursor(state.CursorText)
			if err != nil {
				return err, nil
			}
			if start.IsZero() {
				start = now
			}
			safeEnd := now.Add(-queryCDCSafetyLag)
			end, ok := queryCDCPollWindow(start, now, queryCDCSafetyLag, queryCDCMaxQueryWindow)
			if !ok {
				pollSkipped = true
				safetyLagWait = start.Sub(safeEnd)
				return nil, nil
			}

			pollStart, pollEnd, pollSafeEnd = start, end, safeEnd

			logger.Info("[cdc] starting poll")
			if err := pgMetadata.RecordQueryCDCAttempt(ctx, flowName, sourceTable, time.Now()); err != nil {
				return nil, err
			}

			pollGroup, pollCtx := errgroup.WithContext(ctx)
			pollGroup.Go(func() error {
				var pullErr error
				pullResult, pullErr = srcConn.PullTableRecords(pollCtx, a.CatalogPool, a.OtelManager, &model.PullTableRecordsRequest{
					Env:                    config.Env,
					FlowJobName:            flowName,
					SourceTableIdentifier:  sourceTable,
					SourceTableMapping:     sourceTableMapping,
					TableSchema:            tableNameSchemaMapping[destTable],
					StartTime:              start,
					EndTime:                end,
					SafeEndTime:            safeEnd,
					QueryCDCMaxQueryWindow: queryCDCMaxQueryWindow,
					Stream:                 stream,
				})
				stream.Close()
				if pullErr == nil {
					logger.Info("[cdc] poll done", slog.Int64("bytesProcessed", pullResult.BytesProcessed))
				}
				return pullErr
			})

			hasRecords := !stream.WaitAndCheckEmpty()
			if hasRecords {
				pollGroup.Go(func() error {
					// staging doesn't need the destination server, so a destination
					// outage doesn't abort the source pull
					dstConn, dstClose, syncErr := connectors.GetQueryCDCStagingByName(
						pollCtx, config.Env, a.CatalogPool, config.DestinationName)
					if syncErr != nil {
						return fmt.Errorf("failed to get destination connector: %w", syncErr)
					}
					defer dstClose(pollCtx)

					logger.Info("[cdc] starting sync")
					rowCounts, syncErr = dstConn.SyncQueryCDC(pollCtx, &model.SyncQueryCDCRequest{
						Env:               config.Env,
						FlowJobName:       flowName,
						TableMapping:      tableMapping,
						TableSchema:       tableNameSchemaMapping[destTable],
						Records:           stream.GetRecords(),
						Version:           config.Version,
						BatchID:           nextBatchID,
						SoftDeleteColName: config.SoftDeleteColName,
					})
					if syncErr == nil {
						logger.Info("[cdc] sync done",
							slog.Int("inserts", int(rowCounts.InsertCount.Load())),
							slog.Int("updates", int(rowCounts.UpdateCount.Load())),
							slog.Int("deletes", int(rowCounts.DeleteCount.Load())))
					}
					return syncErr
				})
			}

			return pollGroup.Wait(), nil
		}()
		if fatalErr != nil {
			return a.Alerter.LogFlowError(ctx, flowName, fatalErr)
		}
		if pollSkipped {
			logger.Info("[cdc] waiting for checkpoint to clear safety lag", slog.String("wait", safetyLagWait.String()))
			if err := waitOrDone(ctx, safetyLagWait); err != nil {
				return err
			}
			continue
		}
		if pollErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.Error("[cdc] table poll failed; will retry", slog.Any("error", pollErr))
			if !wasLagging {
				_ = a.Alerter.LogFlowError(ctx, flowName, fmt.Errorf(
					"query-based CDC failed to poll source table %s; replication for other tables will continue: %w",
					sourceTable, pollErr))
				wasLagging = true
			}
			retryWait = queryCDCRetryWait(retryWait, retryCadence)
			logger.Info("[cdc] waiting before retrying failed poll", slog.String("wait", retryWait.String()))
			if err := waitOrDone(ctx, retryWait); err != nil {
				return err
			}
			continue
		}
		wasLagging = false
		retryWait = 0
		nextCursor, err := model.DecodeQueryCDCCursor(pullResult.NextCursor)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, flowName, err)
		}
		catchingUp = syncSchedule != nil && queryCDCCatchingUp(pollStart, pollEnd, nextCursor, pollSafeEnd)

		var numSynced int64
		if rowCounts != nil {
			numSynced = int64(rowCounts.InsertCount.Load() + rowCounts.UpdateCount.Load() + rowCounts.DeleteCount.Load())
		}
		newBatchID := int64(0)
		if numSynced > 0 {
			newBatchID = nextBatchID
		}
		if err := pgMetadata.RecordQueryCDCSync(
			ctx, flowName, sourceTable, pullResult.NextCursor, time.Now(), newBatchID,
		); err != nil {
			return a.Alerter.LogFlowError(ctx, flowName, err)
		}

		if numSynced > 0 {
			totalRecordsSynced.Add(numSynced)
			a.recordSyncMetrics(ctx, destTable, rowCounts, pullResult.BytesProcessed, newBatchID)
			progress.RecordSyncedBatch(newBatchID)
		}
	}
	return ctx.Err()
}

func (a *FlowableActivity) recordSyncMetrics(
	ctx context.Context,
	destTable string,
	rowCounts *model.RecordTypeCounts,
	bytesProcessed int64,
	batchId int64,
) {
	// per table metrics
	dstTableAttr := attribute.String(otel_metrics.DestinationTableNameKey, destTable)
	metricsOptions := metric.WithAttributeSet(attribute.NewSet(dstTableAttr))
	a.OtelManager.Metrics.QueryCDCFetchedBatchesSizeHistogram.Record(ctx, bytesProcessed, metricsOptions)
	a.OtelManager.Metrics.CurrentBatchIdGauge.Record(ctx, batchId, metricsOptions)
	opAndCount := []struct {
		op    string
		count int64
	}{
		{count: int64(rowCounts.InsertCount.Load()), op: "insert"},
		{count: int64(rowCounts.UpdateCount.Load()), op: "update"},
		{count: int64(rowCounts.DeleteCount.Load()), op: "delete"},
	}
	for _, oc := range opAndCount {
		a.OtelManager.Metrics.RecordsSyncedPerTableCounter.Add(ctx, oc.count, metric.WithAttributeSet(attribute.NewSet(
			dstTableAttr,
			attribute.String(otel_metrics.RecordOperationTypeKey, oc.op),
		)))
		a.OtelManager.Metrics.RecordsSyncedPerTableGauge.Record(ctx, oc.count, metric.WithAttributeSet(attribute.NewSet(
			dstTableAttr,
			attribute.String(otel_metrics.RecordOperationTypeKey, oc.op),
		)))
	}

	// global mirror metrics, aligned with event based cdc pipes
	a.OtelManager.Metrics.FetchedBytesCounter.Add(ctx, bytesProcessed)
	a.OtelManager.Metrics.AllFetchedBytesCounter.Add(ctx, bytesProcessed)
	a.OtelManager.Metrics.RecordsSyncedCounter.Add(ctx,
		int64(rowCounts.InsertCount.Load()+rowCounts.UpdateCount.Load()+rowCounts.DeleteCount.Load()))
}

// queryCDCNormalizeLoop inserts one source table's staged batches
// straight into its final destination table as they become available,
// independent of every other table's normalize progress. A normalize failure
// is alerted once per new lagging episode and retried with backoff.
func (a *FlowableActivity) queryCDCNormalizeLoop(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	tableMapping *protos.TableMapping,
	tableNameSchemaMapping map[string]*protos.TableSchema,
	normSem chan struct{},
	progress *syncNormalizeProgress,
) error {
	flowName := config.FlowJobName
	sourceTable := tableMapping.SourceTableIdentifier
	destTable := tableMapping.DestinationTableIdentifier
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("table", sourceTable))
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, a.CatalogPool)

	wasLagging := false
	retryInterval := time.Minute
	for {
		targetBatchID, err := progress.WaitForUnnormalizedBatch(ctx)
		if err != nil {
			return err
		}
		lastNormalized := progress.NormalizedBatchID()

		startBatchID := lastNormalized + 1
		normCounts, normErr, fatalErr := a.normalizeQueryCDCBatches(
			ctx, logger, config, tableMapping, tableNameSchemaMapping, normSem, startBatchID, targetBatchID)
		if fatalErr != nil {
			return a.Alerter.LogFlowError(ctx, flowName, fatalErr)
		}

		if normErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			logger.Error("[cdc] table normalize failed; will retry", slog.Any("error", normErr))
			if !wasLagging {
				_ = a.Alerter.LogFlowError(ctx, flowName, fmt.Errorf(
					"query-based CDC failed to normalize table %s; replication for other tables will continue: %w",
					sourceTable, normErr))
				wasLagging = true
			}
			if err := waitOrDone(ctx, retryInterval); err != nil {
				return err
			}
			retryInterval = min(retryInterval*2, 5*time.Minute)
			continue
		}
		wasLagging = false
		retryInterval = time.Minute

		if err := pgMetadata.RecordQueryCDCNormalize(ctx, flowName, sourceTable, targetBatchID, normCounts, time.Now()); err != nil {
			return a.Alerter.LogFlowError(ctx, flowName, err)
		}
		progress.RecordNormalizedBatch(targetBatchID)
		a.reportQueryCDCNormalized(ctx, logger, flowName, destTable, targetBatchID, normCounts)
	}
}

// normalizeQueryCDCBatches inserts one table's staged batches startBatchID..endBatchID into its
// destination table. normErr is a failed normalize the caller may retry; fatalErr means the
// destination connector could not be created.
func (a *FlowableActivity) normalizeQueryCDCBatches(
	ctx context.Context,
	logger log.Logger,
	config *protos.FlowConnectionConfigsCore,
	tableMapping *protos.TableMapping,
	tableNameSchemaMapping map[string]*protos.TableSchema,
	normalizationSemaphore chan struct{},
	startBatchID int64,
	endBatchID int64,
) (normCounts *model.RecordTypeCounts, normErr error, fatalErr error) {
	// bounded parallelism: only normalize into the destination for up to
	// normParallelism tables at once.
	release, err := acquire(ctx, normalizationSemaphore, logger, "normalize")
	if err != nil {
		return nil, err, nil
	}
	defer release()

	dstConn, dstClose, err := connectors.GetByNameAs[connectors.QueryCDCNormalizeConnector](ctx, config.Env,
		a.CatalogPool, config.DestinationName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get destination connector: %w", err)
	}
	defer dstClose(ctx)

	logger.Info("[cdc] starting normalize",
		slog.Int64("startBatchID", startBatchID), slog.Int64("endBatchID", endBatchID))
	normCounts, err = dstConn.NormalizeQueryCDC(ctx, &model.NormalizeQueryCDCRequest{
		Env:               config.Env,
		FlowJobName:       config.FlowJobName,
		TableMapping:      tableMapping,
		TableSchema:       tableNameSchemaMapping[tableMapping.DestinationTableIdentifier],
		Version:           config.Version,
		Flags:             config.Flags,
		StartBatchID:      startBatchID,
		EndBatchID:        endBatchID,
		SoftDeleteColName: config.SoftDeleteColName,
	})
	return normCounts, err, nil
}

// reportQueryCDCNormalized records the metric and logs for a table whose batches up through
// normalizedBatchID were just normalized.
func (a *FlowableActivity) reportQueryCDCNormalized(
	ctx context.Context,
	logger log.Logger,
	flowName string,
	destTable string,
	normalizedBatchID int64,
	normCounts *model.RecordTypeCounts,
) {
	a.OtelManager.Metrics.LastNormalizedBatchIdGauge.Record(ctx, normalizedBatchID, metric.WithAttributeSet(attribute.NewSet(
		attribute.String(otel_metrics.DestinationTableNameKey, destTable),
	)))
	numReplicated := normCounts.InsertCount.Load() + normCounts.UpdateCount.Load() + normCounts.DeleteCount.Load()
	if numReplicated > 0 {
		a.Alerter.LogFlowInfo(ctx, flowName,
			fmt.Sprintf("replicated %d rows to destination for table %s", numReplicated, destTable))
	}
	logger.Info("[cdc] normalize done", slog.Int64("normalizedBatchID", normalizedBatchID))
}

// queryCDCPendingBatches returns the batches a table has staged but not yet normalized.
func queryCDCPendingBatches(state connmetadata.QueryCDCReplicationState) (startBatchID int64, endBatchID int64, pending bool) {
	return state.NormalizedBatchID + 1, state.SyncedBatchID, state.SyncedBatchID > state.NormalizedBatchID
}

// drainQueryCDC is DrainActivity for the query-based CDC path, where every table keeps its own
// synced and normalized batch IDs. It normalizes each table's pending batches, with the same
// parallelism limit as queryCDCNormalizeLoop. It runs only after SyncFlow has stopped, so the
// tables' synced batch IDs are stable.
func (a *FlowableActivity) drainQueryCDC(ctx context.Context, config *protos.FlowConnectionConfigsCore) error {
	flowName := config.FlowJobName
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(internal.LoggerFromCtx(ctx), a.CatalogPool)

	normParallelism, err := internal.PeerDBQueryCDCNormalizeParallelism(ctx, config.Env)
	if err != nil {
		return fmt.Errorf("failed to get CDC table normalize parallelism: %w", err)
	}
	var normSemaphore chan struct{}
	if normParallelism > 0 {
		normSemaphore = make(chan struct{}, normParallelism)
	}

	tableNameSchemaMapping, err := a.getTableNameSchemaMapping(ctx, flowName)
	if err != nil {
		return fmt.Errorf("failed to get table name schema mapping: %w", err)
	}

	group, groupCtx := errgroup.WithContext(ctx)
	for _, tableMapping := range config.TableMappings {
		group.Go(func() error {
			sourceTable := tableMapping.SourceTableIdentifier
			logger := log.With(internal.LoggerFromCtx(groupCtx), slog.String("table", sourceTable))
			state, err := pgMetadata.GetQueryCDCReplicationState(groupCtx, flowName, sourceTable)
			if err != nil {
				return err
			}
			startBatchID, endBatchID, pending := queryCDCPendingBatches(state)
			if !pending {
				return nil
			}
			normCounts, normErr, fatalErr := a.normalizeQueryCDCBatches(
				groupCtx, logger, config, tableMapping, tableNameSchemaMapping, normSemaphore, startBatchID, endBatchID)
			if fatalErr != nil {
				return fatalErr
			}
			if normErr != nil {
				return fmt.Errorf("failed to drain table %s: %w", sourceTable, normErr)
			}
			if err := pgMetadata.RecordQueryCDCNormalize(groupCtx, flowName, sourceTable, endBatchID, normCounts, time.Now()); err != nil {
				return err
			}
			a.reportQueryCDCNormalized(groupCtx, logger, flowName, tableMapping.DestinationTableIdentifier, endBatchID, normCounts)
			return nil
		})
	}
	return group.Wait()
}
