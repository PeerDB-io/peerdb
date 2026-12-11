package monitoring

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

type CDCBatchInfo struct {
	StartTime   time.Time
	BatchID     int64
	BatchEndlSN int64
	RowsInBatch uint32
}

func InitializeCDCFlow(ctx context.Context, pool shared.CatalogPool, flowJobName string) error {
	if _, err := pool.Exec(ctx,
		`INSERT INTO peerdb_stats.cdc_flows(flow_name,latest_lsn_at_source,latest_lsn_at_target) VALUES($1,0,0) ON CONFLICT DO NOTHING`,
		flowJobName,
	); err != nil {
		return fmt.Errorf("error while inserting flow into cdc_flows: %w", err)
	}
	return nil
}

func UpdateLatestLSNAtSourceForCDCFlow(ctx context.Context, pool shared.CatalogPool, flowJobName string,
	latestLSNAtSource int64,
) error {
	if _, err := pool.Exec(ctx,
		"UPDATE peerdb_stats.cdc_flows SET latest_lsn_at_source=$1 WHERE flow_name=$2",
		uint64(latestLSNAtSource), flowJobName,
	); err != nil {
		return fmt.Errorf("[source] error while updating flow in cdc_flows: %w", err)
	}
	return nil
}

func UpdateLatestLSNAtTargetForCDCFlow(ctx context.Context, pool shared.CatalogPool, flowJobName string,
	latestLSNAtTarget int64,
) error {
	if _, err := pool.Exec(ctx,
		"UPDATE peerdb_stats.cdc_flows SET latest_lsn_at_target=$1 WHERE flow_name=$2",
		uint64(latestLSNAtTarget), flowJobName,
	); err != nil {
		return fmt.Errorf("[target] error while updating flow in cdc_flows: %w", err)
	}
	return nil
}

func AddCDCBatchForFlow(ctx context.Context, pool shared.CatalogPool, flowJobName string,
	batchInfo CDCBatchInfo,
) error {
	if _, err := pool.Exec(ctx,
		`INSERT INTO peerdb_stats.cdc_batches(flow_name,batch_id,rows_in_batch,batch_start_lsn,batch_end_lsn,
		start_time) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
		flowJobName, batchInfo.BatchID, batchInfo.RowsInBatch, 0,
		uint64(batchInfo.BatchEndlSN), batchInfo.StartTime,
	); err != nil {
		return fmt.Errorf("error while inserting batch into cdc_batch: %w", err)
	}
	return nil
}

func UpdateNumRowsAndEndLSNForCDCBatch(
	ctx context.Context,
	pool shared.CatalogPool,
	flowJobName string,
	batchID int64,
	numRows uint32,
	batchEndCheckpoint model.CdcCheckpoint,
	firstRowReceivedAt *time.Time,
	firstRowCommitTime *time.Time,
) error {
	if _, err := pool.Exec(ctx,
		`UPDATE peerdb_stats.cdc_batches
		SET rows_in_batch=$1, batch_end_lsn=$2, batch_end_lsn_text=$3, sync_time=NOW(),
		first_row_received_at=$4, first_row_commit_time=$5
		WHERE flow_name=$6 AND batch_id=$7`,
		numRows, uint64(batchEndCheckpoint.ID), batchEndCheckpoint.Text,
		firstRowReceivedAt, firstRowCommitTime, flowJobName, batchID,
	); err != nil {
		return fmt.Errorf("error while updating batch in cdc_batch: %w", err)
	}
	return nil
}

func UpdateEndTimeForCDCBatch(
	ctx context.Context,
	pool shared.CatalogPool,
	flowJobName string,
	batchID int64,
) error {
	if _, err := pool.Exec(ctx,
		`UPDATE peerdb_stats.cdc_batches
		SET end_time = NOW()
		WHERE flow_name = $1 AND batch_id <= $2 AND end_time IS NULL`,
		flowJobName, batchID,
	); err != nil {
		return fmt.Errorf("error while updating batch in cdc_batch: %w", err)
	}
	return nil
}

func GetFirstRowTimesForBatchRange(
	ctx context.Context,
	pool shared.CatalogPool,
	flowJobName string,
	startBatchID int64,
	endBatchID int64,
) (time.Time, time.Time, bool, error) {
	var minReceivedAt, minCommitTime *time.Time
	if err := pool.QueryRow(ctx,
		`SELECT MIN(first_row_received_at), MIN(first_row_commit_time)
		FROM peerdb_stats.cdc_batches
		WHERE flow_name=$1 AND batch_id BETWEEN $2 AND $3 AND first_row_received_at IS NOT NULL`,
		flowJobName, startBatchID, endBatchID,
	).Scan(&minReceivedAt, &minCommitTime); err != nil {
		return time.Time{}, time.Time{}, false, fmt.Errorf("error while querying first row times: %w", err)
	}
	if minReceivedAt == nil || minCommitTime == nil {
		return time.Time{}, time.Time{}, false, nil
	}
	return *minReceivedAt, *minCommitTime, true, nil
}

func GetPendingNormalizeLagByFlow(
	ctx context.Context,
	pool shared.CatalogPool,
) (map[string]int64, error) {
	// using catalog time to avoid clock skew with ScheduledTasks
	rows, err := pool.Query(ctx,
		`SELECT flow_name, (EXTRACT(EPOCH FROM (NOW() - MIN(sync_time))) * 1000000)::bigint
		FROM peerdb_stats.cdc_batches
		WHERE end_time IS NULL AND sync_time IS NOT NULL
		GROUP BY flow_name`)
	if err != nil {
		return nil, fmt.Errorf("error while querying normalize lag: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int64)
	for rows.Next() {
		var flowName string
		var lagMicroseconds int64
		if err := rows.Scan(&flowName, &lagMicroseconds); err != nil {
			return nil, fmt.Errorf("error while scanning normalize lag row: %w", err)
		}
		result[flowName] = lagMicroseconds
	}
	return result, rows.Err()
}

func AddCDCBatchTablesForFlow(
	ctx context.Context,
	pool shared.CatalogPool,
	flowJobName string,
	batchID int64,
	tableNameRowsMapping map[string]*model.RecordTypeCounts,
	otelManager *otel_metrics.OtelManager,
) error {
	var recordAggregateMetrics bool
	if enabled, err := internal.PeerDBMetricsRecordAggregatesEnabled(ctx, nil); err == nil && enabled {
		recordAggregateMetrics = true
	}

	insertBatchTablesTx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("error while beginning transaction for inserting statistics: %w", err)
	}
	defer shared.RollbackTx(insertBatchTablesTx, internal.LoggerFromCtx(ctx))
	type opWithValue struct {
		op    string
		count int32
	}

	var syncedTablesCount int64
	tableNameOperations := make(map[string][3]opWithValue, len(tableNameRowsMapping))
	for destinationTableName, rowCounts := range tableNameRowsMapping {
		inserts := rowCounts.InsertCount.Load()
		updates := rowCounts.UpdateCount.Load()
		deletes := rowCounts.DeleteCount.Load()
		if inserts+updates+deletes > 0 {
			syncedTablesCount++
		}
		if recordAggregateMetrics {
			tableNameOperations[destinationTableName] = [3]opWithValue{
				{op: otel_metrics.RecordOperationTypeInsert, count: inserts},
				{op: otel_metrics.RecordOperationTypeUpdate, count: updates},
				{op: otel_metrics.RecordOperationTypeDelete, count: deletes},
			}
		}
		totalRows := inserts + updates + deletes

		// Update the aggregated counts table
		query := `
			INSERT INTO peerdb_stats.cdc_table_aggregate_counts AS stats (
				flow_name,
				destination_table_name,
				inserts_count,
				updates_count,
				deletes_count,
				total_count,
				latest_batch_id,
				last_updated_at
			)
			VALUES (
				$1,   -- flow_name
				$2,   -- destination_table_name
				$3,   -- inserts_count
				$4,   -- updates_count
				$5,   -- deletes_count
				$6,   -- total_count
				$7,   -- latest_batch_id
				NOW() -- last_updated_at
			)
			ON CONFLICT (flow_name, destination_table_name)
			DO UPDATE
			SET
				inserts_count     = stats.inserts_count + EXCLUDED.inserts_count,
				updates_count     = stats.updates_count + EXCLUDED.updates_count,
				deletes_count     = stats.deletes_count + EXCLUDED.deletes_count,
				total_count       = stats.total_count + EXCLUDED.total_count,
				latest_batch_id   = GREATEST(stats.latest_batch_id, EXCLUDED.latest_batch_id),
				last_updated_at   = NOW()
		`

		if _, err := insertBatchTablesTx.Exec(ctx, query,
			flowJobName,
			destinationTableName,
			inserts,
			updates,
			deletes,
			totalRows,
			batchID,
		); err != nil {
			return fmt.Errorf("error while updating aggregate statistics in cdc_table_aggregate_counts: %w", err)
		}
	}
	if err := insertBatchTablesTx.Commit(ctx); err != nil {
		return fmt.Errorf("error while committing transaction for inserting and updating statistics: %w", err)
	}

	for destinationTableName, operations := range tableNameOperations {
		for _, opAndCount := range operations {
			otelManager.Metrics.RecordsSyncedPerTableCounter.Add(ctx, int64(opAndCount.count), metric.WithAttributeSet(attribute.NewSet(
				attribute.String(otel_metrics.DestinationTableNameKey, destinationTableName),
				attribute.String(otel_metrics.RecordOperationTypeKey, opAndCount.op),
			)))
		}
	}
	return nil
}

func RecordQRepRun(
	ctx context.Context,
	pool shared.CatalogPool,
	config *protos.QRepConfig,
	runUUID string,
	parentMirrorName string,
) error {
	if _, err := pool.Exec(ctx,
		"INSERT INTO peerdb_stats.qrep_runs(flow_name,run_uuid,source_table,destination_table,parent_mirror_name)"+
			" VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
		config.GetFlowJobName(), runUUID, config.WatermarkTable, config.DestinationTableIdentifier, parentMirrorName,
	); err != nil {
		return fmt.Errorf("error inserting into qrep_runs: %w", err)
	}
	return nil
}

func NoQRepPartitionCompletedSince(ctx context.Context, pool shared.CatalogPool, parentMirrorName string, cutoff time.Time) (bool, error) {
	var stalled bool
	if err := pool.QueryRow(ctx,
		`SELECT COALESCE(MAX(end_time) < $2::timestamp, true) FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name=$1`,
		parentMirrorName, cutoff,
	).Scan(&stalled); err != nil {
		return false, fmt.Errorf("error while reading last completed partition of mirror %s: %w", parentMirrorName, err)
	}
	return stalled, nil
}

func RecordQRepPartitions(
	ctx context.Context,
	logger log.Logger,
	pool shared.CatalogPool,
	config *protos.QRepConfig,
	runUUID string,
	partitions []*protos.QRepPartition,
	parentMirrorName string,
) error {
	flowJobName := config.GetFlowJobName()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("error while starting transaction to add qrep partitions: %w", err)
	}
	defer shared.RollbackTx(tx, logger)

	for _, partition := range partitions {
		if err := addPartitionToQRepRun(ctx, tx, flowJobName, runUUID, partition, parentMirrorName); err != nil {
			return fmt.Errorf("unable to add partition to qrep run: %w", err)
		}
	}

	return tx.Commit(ctx)
}

func UpdateStartTimeForQRepRun(ctx context.Context, pool shared.CatalogPool, runUUID string) error {
	if _, err := pool.Exec(ctx,
		"UPDATE peerdb_stats.qrep_runs SET start_time=$1, fetch_complete=true WHERE run_uuid=$2",
		time.Now(), runUUID,
	); err != nil {
		return fmt.Errorf("error while updating start time for run_uuid %s in qrep_runs: %w", runUUID, err)
	}

	return nil
}

func MarkQRepRunFailed(ctx context.Context, pool shared.CatalogPool, runUUID string) error {
	if _, err := pool.Exec(ctx,
		"UPDATE peerdb_stats.qrep_runs SET failed=true, end_time=COALESCE(end_time,$1)"+
			" WHERE run_uuid=$2 AND consolidate_complete=false",
		time.Now(), runUUID,
	); err != nil {
		return fmt.Errorf("error while marking run_uuid %s as failed in qrep_runs: %w", runUUID, err)
	}

	return nil
}

func UpdateEndTimeForQRepRun(ctx context.Context, pool shared.CatalogPool, runUUID string) error {
	if _, err := pool.Exec(ctx,
		"UPDATE peerdb_stats.qrep_runs SET end_time=$1, consolidate_complete=true WHERE run_uuid=$2",
		time.Now(), runUUID,
	); err != nil {
		return fmt.Errorf("error while updating end time for run_uuid %s in qrep_runs: %w", runUUID, err)
	}

	return nil
}

func AppendSlotSizeInfo(
	ctx context.Context,
	pool shared.CatalogPool,
	peerName string,
	slotInfo *protos.SlotInfo,
) error {
	if _, err := pool.Exec(ctx,
		"INSERT INTO peerdb_stats.peer_slot_size"+
			"(peer_name, slot_name, restart_lsn, redo_lsn, confirmed_flush_lsn, slot_size, wal_status) "+
			"VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING;",
		peerName,
		slotInfo.SlotName,
		slotInfo.RestartLSN,
		slotInfo.RedoLSN,
		slotInfo.ConfirmedFlushLSN,
		slotInfo.LagInMb,
		slotInfo.WalStatus,
	); err != nil {
		return fmt.Errorf("error while upserting row for slot_size: %w", err)
	}

	return nil
}

func addPartitionToQRepRun(ctx context.Context, tx pgx.Tx, flowJobName string,
	runUUID string, partition *protos.QRepPartition, parentMirrorName string,
) error {
	if partition == nil {
		internal.LoggerFromCtx(ctx).Info("cannot add nil partition to qrep run",
			slog.String(string(shared.FlowNameKey), parentMirrorName))
		return fmt.Errorf("cannot add nil partition to qrep run")
	}

	var rangeStart, rangeEnd *string
	if partition.RangeOffloaded {
		internal.LoggerFromCtx(ctx).Info(
			"omitting partition_start/partition_end from qrep_partitions because it's offloaded",
			slog.String("partitionId", partition.PartitionId))
	} else if partition.Range != nil {
		switch x := partition.Range.Range.(type) {
		case *protos.PartitionRange_IntRange:
			rangeStart, rangeEnd = new(strconv.FormatInt(x.IntRange.Start, 10)), new(strconv.FormatInt(x.IntRange.End, 10))
		case *protos.PartitionRange_NumericRange:
			rangeStart, rangeEnd = new(strconv.FormatInt(x.NumericRange.Start, 10)), new(strconv.FormatInt(x.NumericRange.End, 10))
		case *protos.PartitionRange_UintRange:
			rangeStart, rangeEnd = new(strconv.FormatUint(x.UintRange.Start, 10)), new(strconv.FormatUint(x.UintRange.End, 10))
		case *protos.PartitionRange_TimestampRange:
			rangeStart, rangeEnd = new(x.TimestampRange.Start.AsTime().String()), new(x.TimestampRange.End.AsTime().String())
		case *protos.PartitionRange_TidRange:
			rangeStartValue, err := pgtype.TID{
				BlockNumber:  x.TidRange.Start.BlockNumber,
				OffsetNumber: uint16(x.TidRange.Start.OffsetNumber),
				Valid:        true,
			}.Value()
			if err != nil {
				return fmt.Errorf("unable to encode TID as string: %w", err)
			}
			rangeStart = new(rangeStartValue.(string))

			rangeEndValue, err := pgtype.TID{
				BlockNumber:  x.TidRange.End.BlockNumber,
				OffsetNumber: uint16(x.TidRange.End.OffsetNumber),
				Valid:        true,
			}.Value()
			if err != nil {
				return fmt.Errorf("unable to encode TID as string: %w", err)
			}
			rangeEnd = new(rangeEndValue.(string))
		case *protos.PartitionRange_ObjectIdRange:
			rangeStart, rangeEnd = &x.ObjectIdRange.Start, &x.ObjectIdRange.End
		case *protos.PartitionRange_StringRange:
			// quote so bytes that postgres text columns reject (e.g. NUL, which
			// would wedge the snapshot in a retry loop) become visible escapes
			rangeStart, rangeEnd = new(strconv.Quote(x.StringRange.Start)), new(strconv.Quote(x.StringRange.End))
		case *protos.PartitionRange_NullRange:
			// leave rangeStart and rangeEnd as nil
		default:
			return fmt.Errorf("unknown range type: %v", x)
		}
	} else if !partition.FullTablePartition && len(partition.ChildTableRanges) == 0 {
		internal.LoggerFromCtx(ctx).Warn("[monitoring]: partition "+partition.PartitionId+" has nil range",
			slog.String(string(shared.FlowNameKey), parentMirrorName))
	}

	var childTableBlockRangesJSON []byte
	if len(partition.ChildTableRanges) > 0 {
		internal.LoggerFromCtx(ctx).Info("Child table ranges detected")
		var err error
		childTableBlockRangesJSON, err = json.Marshal(partition.ChildTableRanges)
		if err != nil {
			return fmt.Errorf("failed to marshal child table block ranges: %w", err)
		}
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO peerdb_stats.qrep_partitions
		(flow_name,run_uuid,partition_uuid,partition_start,partition_end,restart_count,parent_mirror_name,child_table_ranges)
		 VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(run_uuid,partition_uuid) DO UPDATE SET
		 restart_count=qrep_partitions.restart_count+1`,
		flowJobName, runUUID, partition.PartitionId, rangeStart, rangeEnd, 0, parentMirrorName, childTableBlockRangesJSON,
	); err != nil {
		return fmt.Errorf("error while inserting qrep partition in qrep_partitions: %w", err)
	}

	return nil
}

func UpdateStartTimeForPartition(
	ctx context.Context,
	pool shared.CatalogPool,
	runUUID string,
	partition *protos.QRepPartition,
	startTime time.Time,
) error {
	if _, err := pool.Exec(ctx,
		`UPDATE peerdb_stats.qrep_partitions SET start_time=$1 WHERE run_uuid=$2 AND partition_uuid=$3`,
		startTime, runUUID, partition.PartitionId,
	); err != nil {
		return fmt.Errorf("error while updating qrep partition in qrep_partitions: %w", err)
	}
	return nil
}

func UpdatePullEndTimeAndRowsForPartition(ctx context.Context, pool shared.CatalogPool, runUUID string,
	partition *protos.QRepPartition, rowsInPartition int64,
) error {
	if _, err := pool.Exec(ctx,
		`UPDATE peerdb_stats.qrep_partitions SET pull_end_time=$1,rows_in_partition=$2 WHERE run_uuid=$3 AND partition_uuid=$4`,
		time.Now(), rowsInPartition, runUUID, partition.PartitionId,
	); err != nil {
		return fmt.Errorf("error while updating qrep partition in qrep_partitions: %w", err)
	}
	return nil
}

func UpdateEndTimeAndRowsSyncedForPartition(ctx context.Context, pool shared.CatalogPool, rowsSynced int64, runUUID string,
	partition *protos.QRepPartition,
) error {
	if _, err := pool.Exec(ctx,
		`UPDATE peerdb_stats.qrep_partitions
		SET end_time=$1, rows_synced=CASE WHEN $2::bigint > 0 THEN $2 ELSE rows_synced END
		WHERE run_uuid=$3 AND partition_uuid=$4`,
		time.Now(), rowsSynced, runUUID, partition.PartitionId,
	); err != nil {
		return fmt.Errorf("error while completing qrep partition in qrep_partitions: %w", err)
	}
	return nil
}

func DeleteMirrorStats(ctx context.Context, logger log.Logger, pool shared.CatalogPool, flowJobName string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("error while starting transaction to delete metadata: %w", err)
	}
	defer shared.RollbackTx(tx, logger)

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("error while deleting qrep_partitions: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.qrep_runs WHERE parent_mirror_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("error while deleting qrep_runs: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.cdc_batches WHERE flow_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("error while deleting cdc_batches: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.cdc_table_aggregate_counts WHERE flow_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("error while deleting cdc_table_aggregate_counts: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.cdc_flows WHERE flow_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("error while deleting cdc_flows: %w", err)
	}

	return tx.Commit(ctx)
}

func AuditSchemaDelta(ctx context.Context, pool *pgxpool.Pool,
	flowJobName string, rec *protos.TableSchemaDelta,
) error {
	activityInfo := activity.GetInfo(ctx)
	workflowID := activityInfo.WorkflowExecution.ID
	runID := activityInfo.WorkflowExecution.RunID

	if _, err := pool.Exec(ctx,
		`INSERT INTO
			 peerdb_stats.schema_deltas_audit_log(flow_job_name,workflow_id,run_id,delta_info)
			 VALUES($1,$2,$3,$4)`,
		flowJobName, workflowID, runID, rec); err != nil {
		return fmt.Errorf("failed to insert row into table: %w", err)
	}
	return nil
}
