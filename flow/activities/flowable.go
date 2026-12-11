package activities

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	lua "github.com/yuin/gopher-lua"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/alerting"
	"github.com/PeerDB-io/peerdb/flow/connectors"
	connmetadata "github.com/PeerDB-io/peerdb/flow/connectors/external_metadata"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils/monitoring"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/pua"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/telemetry"
)

const syncFlowHeartbeatInterval = 19 * time.Second

type CheckMetadataTablesResult struct {
	NeedsSetupMetadataTables bool
}

type FlowableActivity struct {
	CatalogPool    shared.CatalogPool
	Alerter        *alerting.Alerter
	OtelManager    *otel_metrics.OtelManager
	TemporalClient client.Client
}

type QRepStreamCloser interface {
	HandleQRepSyncError(error)
	Close(error)
}

func cdcIdleTimeout(value int) time.Duration {
	if value == 0 {
		value = 10
	}
	return time.Duration(value) * time.Second
}

func getInitialNormalizeBatchID(
	ctx context.Context,
	logger log.Logger,
	catalogPool shared.CatalogPool,
	env map[string]string,
	destinationName string,
	destinationType protos.DBType,
	flowName string,
) (int64, error) {
	// Postgres keeps normalize progress in destination-local metadata.
	if destinationType == protos.DBType_POSTGRES {
		dstPgConn, dstClose, err := connectors.GetPostgresConnectorByName(ctx, env, catalogPool, destinationName)
		if err != nil {
			return 0, fmt.Errorf("failed to get postgres destination connector for normalize state: %w", err)
		}
		defer dstClose(ctx)
		return dstPgConn.GetLastNormalizeBatchID(ctx, flowName)
	}

	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, catalogPool)
	// Unsupported-normalize sinks do not persist normalize_batch_id, so after restart this may
	// be behind until the first no-op normalize advances the in-memory watermark again.
	// Proper fix for this would ideally need a way to query connector capabilities without creating one which comes with a ping
	return pgMetadata.GetLastNormalizeBatchID(ctx, flowName)
}

func getLastSyncBatchID(
	ctx context.Context,
	logger log.Logger,
	catalogPool shared.CatalogPool,
	env map[string]string,
	destinationName string,
	destinationType protos.DBType,
	flowName string,
) (int64, error) {
	if destinationType == protos.DBType_POSTGRES {
		dstPgConn, dstClose, err := connectors.GetPostgresConnectorByName(ctx, env, catalogPool, destinationName)
		if err != nil {
			return 0, fmt.Errorf("failed to get postgres destination connector for sync state: %w", err)
		}
		defer dstClose(ctx)
		return dstPgConn.GetLastSyncBatchID(ctx, flowName)
	}

	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, catalogPool)
	return pgMetadata.GetLastSyncBatchID(ctx, flowName)
}

func (a *FlowableActivity) Alert(
	ctx context.Context,
	alert *protos.AlertInput,
) error {
	_ = a.Alerter.LogFlowError(ctx, alert.FlowName, errors.New(alert.Message))
	return nil
}

func (a *FlowableActivity) CheckConnection(
	ctx context.Context,
	config *protos.SetupInput,
) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowName)
	conn, connClose, err := connectors.GetByNameAs[connectors.Connector](ctx, config.Env, a.CatalogPool, config.PeerName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil
		}
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer connClose(ctx)

	if err = conn.ConnectionActive(ctx); err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("connection not active: %w", err))
	}

	return nil
}

func (a *FlowableActivity) CheckMetadataTables(
	ctx context.Context,
	config *protos.SetupInput,
) (*CheckMetadataTablesResult, error) {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowName)
	conn, connClose, err := connectors.GetByNameAs[connectors.CDCSyncConnector](ctx, config.Env, a.CatalogPool, config.PeerName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer connClose(ctx)

	needsSetup, err := conn.NeedsSetupMetadataTables(ctx)
	if err != nil {
		return nil, err
	}

	return &CheckMetadataTablesResult{
		NeedsSetupMetadataTables: needsSetup,
	}, nil
}

func (a *FlowableActivity) SetupMetadataTables(ctx context.Context, config *protos.SetupInput) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowName)
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.CDCSyncConnector](ctx, config.Env, a.CatalogPool, config.PeerName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer dstClose(ctx)

	if err := dstConn.SetupMetadataTables(ctx); err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to setup metadata tables: %w", err))
	}

	return nil
}

func (a *FlowableActivity) EnsurePullability(
	ctx context.Context,
	config *protos.EnsurePullabilityBatchInput,
) (*protos.EnsurePullabilityBatchOutput, error) {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.CDCPullConnectorCore](ctx, nil, a.CatalogPool, config.PeerName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer srcClose(ctx)

	output, err := srcConn.EnsurePullability(ctx, config)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to ensure pullability: %w", err))
	}

	return output, nil
}

func isQueryCDCPath(
	flowConfig *protos.FlowConnectionConfigsCore,
	destinationType protos.DBType,
) bool {
	return flowConfig.GetBigqueryCdcConfig() != nil && destinationType == protos.DBType_CLICKHOUSE
}

// CreateRawTable creates a raw table in the destination flowable.
func (a *FlowableActivity) CreateRawTable(
	ctx context.Context,
	config *protos.CreateRawTableInput,
) (*protos.CreateRawTableOutput, error) {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)

	destinationType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.PeerName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to load destination peer type: %w", err))
	}
	flowConfig, err := internal.FetchConfigFromDB(ctx, a.CatalogPool, config.FlowJobName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to fetch flow config: %w", err))
	}

	var rawTableIdentifier string
	// The query-based CDC path writes typed Avro straight into each
	// destination table, so there's no _peerdb_raw_* table to create.
	if !isQueryCDCPath(flowConfig, destinationType) {
		dstConn, dstClose, err := connectors.GetByNameAs[connectors.CDCSyncConnector](ctx, nil, a.CatalogPool, config.PeerName)
		if err != nil {
			return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get connector: %w", err))
		}
		defer dstClose(ctx)

		res, err := dstConn.CreateRawTable(ctx, config)
		if err != nil {
			return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
		// CreateRawTable return (nil, nil) for no-op destinations (S3/GCS/MinIO, Postgres)
		if res != nil {
			rawTableIdentifier = res.TableIdentifier
		}
	}

	if err := monitoring.InitializeCDCFlow(ctx, a.CatalogPool, config.FlowJobName); err != nil {
		return nil, err
	}

	return &protos.CreateRawTableOutput{TableIdentifier: rawTableIdentifier}, nil
}

// SetupTableSchema populates table_schema_mapping
func (a *FlowableActivity) SetupTableSchema(
	ctx context.Context,
	config *protos.SetupTableSchemaBatchInput,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "getting table schema"
	})
	defer shutdown()

	logger := internal.LoggerFromCtx(ctx)
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowName)
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.GetTableSchemaConnector](ctx, config.Env, a.CatalogPool, config.PeerName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get GetTableSchemaConnector: %w", err))
	}
	defer srcClose(ctx)

	tableNameSchemaMapping, err := srcConn.GetTableSchema(ctx, config.Env, config.Version, config.System, config.TableMappings)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get GetTableSchemaConnector: %w", err))
	}
	processed := internal.BuildProcessedSchemaMapping(config.TableMappings, tableNameSchemaMapping, logger)

	tx, err := a.CatalogPool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer shared.RollbackTx(tx, logger)

	for k, v := range processed {
		processedBytes, err := proto.Marshal(v)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			"insert into table_schema_mapping(flow_name, table_name, table_schema) values ($1, $2, $3) "+
				"on conflict (flow_name, table_name) do update set table_schema = $3",
			config.FlowName,
			k,
			processedBytes,
		); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// CreateNormalizedTable creates normalized tables in destination.
func (a *FlowableActivity) CreateNormalizedTable(
	ctx context.Context,
	config *protos.SetupNormalizedTableBatchInput,
) (*protos.SetupNormalizedTableBatchOutput, error) {
	numTablesSetup := atomic.Uint32{}
	numTablesToSetup := atomic.Int32{}

	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return fmt.Sprintf("setting up normalized tables - %d of %d done", numTablesSetup.Load(), numTablesToSetup.Load())
	})
	defer shutdown()

	logger := internal.LoggerFromCtx(ctx)
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowName)
	a.Alerter.LogFlowInfo(ctx, config.FlowName, "Setting up destination tables")
	conn, connClose, err := connectors.GetByNameAs[connectors.NormalizedTablesConnector](ctx, config.Env, a.CatalogPool, config.PeerName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			logger.Info("Connector does not implement normalized tables")
			return nil, nil
		}
		return nil, a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer connClose(ctx)

	tx, err := conn.StartSetupNormalizedTables(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to setup normalized tables tx: %w", err)
	}
	defer conn.CleanupSetupNormalizedTables(ctx, tx)

	tableNameSchemaMapping, err := a.getTableNameSchemaMapping(ctx, config.FlowName)
	if err != nil {
		return nil, err
	}

	sourceType, err := connectors.LoadFlowSourcePeerType(ctx, a.CatalogPool, config.FlowName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowName, fmt.Errorf("failed to load source peer type: %w", err))
	}

	numTablesToSetup.Store(int32(len(tableNameSchemaMapping)))
	tableExistsMapping := make(map[string]bool, len(tableNameSchemaMapping))
	for _, tableMapping := range config.TableMappings {
		tableIdentifier := tableMapping.DestinationTableIdentifier
		tableSchema := tableNameSchemaMapping[tableIdentifier]
		existing, err := conn.SetupNormalizedTable(
			ctx,
			tx,
			config,
			tableIdentifier,
			tableSchema,
			sourceType,
		)
		if err != nil {
			return nil, a.Alerter.LogFlowError(ctx, config.FlowName,
				fmt.Errorf("failed to setup normalized table %s: %w", tableIdentifier, err),
			)
		}
		tableExistsMapping[tableIdentifier] = existing

		numTablesSetup.Add(1)
		if !existing {
			a.Alerter.LogFlowInfo(ctx, config.FlowName, "created table "+tableIdentifier+" in destination")
		} else {
			logger.Info("table already exists " + tableIdentifier)
		}
	}

	if err := conn.FinishSetupNormalizedTables(ctx, tx); err != nil {
		return nil, fmt.Errorf("failed to commit normalized tables tx: %w", err)
	}

	a.Alerter.LogFlowInfo(ctx, config.FlowName, "All destination tables have been setup")

	return &protos.SetupNormalizedTableBatchOutput{
		TableExistsMapping: tableExistsMapping,
	}, nil
}

// DrainActivity runs only after SyncFlow has stopped, so the committed batch boundary is stable.
func (a *FlowableActivity) DrainActivity(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	options *protos.SyncFlowOptions,
) error {
	// Config keeps the table mappings the mirror started with, options also the tables added since.
	// Normalize must see the column settings of added tables too (same as SyncFlow).
	// Similar case as the one https://github.com/PeerDB-io/peerdb/pull/4998 fixed.
	if options != nil {
		config = proto.CloneOf(config)
		config.TableMappings = options.TableMappings
	}

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	ctx = internal.WithOperationContext(ctx, protos.FlowOperation_FLOW_OPERATION_NORMALIZE)
	shutdown := common.HeartbeatRoutine(ctx, func() string { return "draining committed CDC batches" })
	defer shutdown()

	logger := internal.LoggerFromCtx(ctx)
	destinationType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.DestinationName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	// Query-based CDC tracks batches per table and has its own normalize.
	// (e.g: BigQuery source)
	if isQueryCDCPath(config, destinationType) {
		if err := a.drainQueryCDC(ctx, config); err != nil {
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
	} else { // Event subscription based CDC: Postgres, MySQL, MongoDB, ...
		sourceType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.SourceName)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
		lastNormBatchID, err := getInitialNormalizeBatchID(
			ctx, logger, a.CatalogPool, config.Env, config.DestinationName, destinationType, config.FlowJobName,
		)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
		batchID, err := getLastSyncBatchID(
			ctx, logger, a.CatalogPool, config.Env, config.DestinationName, destinationType, config.FlowJobName,
		)
		if err != nil {
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
		progress := newSyncNormalizeProgress(batchID, lastNormBatchID)
		if err := a.startNormalize(ctx, config, sourceType, batchID, progress); err != nil {
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}
	}
	return nil
}

func (a *FlowableActivity) SyncFlow(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	options *protos.SyncFlowOptions,
) error {
	activityCtx := ctx
	// Heartbeats connector setup below, which must not exceed the activity's heartbeat
	// timeout. Each sync path replaces it with its own heartbeat once it takes over.
	stopSetupHeartbeat := sync.OnceFunc(common.HeartbeatRoutineEvery(activityCtx, syncFlowHeartbeatInterval, func() string { return "setup" }))
	defer stopSetupHeartbeat()

	ctx, cancelCtx := context.WithCancel(ctx)
	defer cancelCtx()

	// config keeps the table mappings the mirror started with, options also the tables added since:
	// normalize must see the column settings of added tables too
	if options != nil {
		config = proto.CloneOf(config)
		config.TableMappings = options.TableMappings
	}

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	// This is kept here and not deeper as we can have errors during SetupReplConn
	ctx = internal.WithOperationContext(ctx, protos.FlowOperation_FLOW_OPERATION_SYNC)
	logger := internal.LoggerFromCtx(ctx)

	var shutDown atomic.Bool
	if workerStopChan := activity.GetWorkerStopChannel(ctx); workerStopChan != nil {
		go func() {
			select {
			case <-workerStopChan:
				logger.Info("worker is stopping, shutting down SyncFlow")
				shutDown.Store(true)
				// when worker begins to shut down, worker stop channel is closed immediately,
				// but it does not cancel the activity context until after WorkerStopTimeout.
				// so we explicitly call cancelCtx() to gracefully terminate sync and normalize
				cancelCtx()
			case <-ctx.Done():
				// exit guard to prevent goroutine leak
			}
		}()
	}

	// Temporal delivers cancellation only with the next heartbeat response, so also watch the catalog
	// to stop promptly on pause without needing frequent heartbeats. Reuses shutDown so both sync
	// paths treat the resulting cancel as a clean stop rather than a failure.
	// Jitter the first poll so mirrors restarted together by a worker rollout don't poll in lockstep.
	// cancelCtx on pause ends the interval, as ctx is its parent.
	common.Interval(ctx, 10*time.Second, func() {
		// lookup errors are retried on the next tick, a catalog blip must never stop a healthy sync
		// bound the lookup so a starved catalog pool or hung query can't hold a connection slot indefinitely
		pollCtx, cancelPoll := context.WithTimeout(ctx, 5*time.Second)
		status, err := internal.GetWorkflowStatusByName(pollCtx, a.CatalogPool, config.FlowJobName)
		cancelPoll()
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("failed to poll flow status for stop request", slog.Any("error", err))
			}
		} else {
			switch status {
			case protos.FlowStatus_STATUS_PAUSING,
				protos.FlowStatus_STATUS_TERMINATING,
				protos.FlowStatus_STATUS_TERMINATED:
				logger.Info("flow is stopping, shutting down SyncFlow", slog.Any("status", status))
				shutDown.Store(true)
				cancelCtx()
			}
		}
	}, common.WithIntervalJitter())

	destinationType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.DestinationName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to load destination peer type: %w", err))
	}
	sourceType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.SourceName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to load source peer type: %w", err))
	}

	srcConn, srcClose, err := connectors.GetByNameWithCDCDestinationTypeAs[connectors.CDCPullConnectorCore](
		ctx, config.Env, a.CatalogPool, config.SourceName, destinationType,
	)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	defer func() {
		// The sync path has stopped its heartbeat by the time it returns. Keep the
		// activity alive while closing the source, even after a worker shutdown has
		// canceled the derived sync context.
		stopSetupHeartbeat()
		stopCloseHeartbeat := common.HeartbeatRoutineEvery(activityCtx, syncFlowHeartbeatInterval, func() string { return "closing source" })
		defer stopCloseHeartbeat()
		srcClose(ctx)
	}()

	if err := srcConn.SetupReplConn(ctx, config.Env); err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}

	stopSetupHeartbeat()
	if isQueryCDCPath(config, destinationType) {
		return a.syncFlowQueryCDC(ctx, config, options, srcConn.(connectors.QueryCDCPullConnector), &shutDown)
	}

	return a.syncFlowSharedStream(ctx, config, options, srcConn, destinationType, sourceType, &shutDown)
}

// syncFlowSharedStream runs the classic shared-stream CDC path: a single pull+sync
// loop for the whole mirror feeding a single normalize loop, with all tables sharing
// one batch counter and one backpressure window.
func (a *FlowableActivity) syncFlowSharedStream(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	options *protos.SyncFlowOptions,
	srcConn connectors.CDCPullConnectorCore,
	destinationType protos.DBType,
	sourceType protos.DBType,
	shutDown *atomic.Bool,
) error {
	logger := internal.LoggerFromCtx(ctx)

	var currentSyncFlowNum atomic.Int32
	var totalRecordsSynced atomic.Int64
	var normalizingBatchID atomic.Int64
	var normalizeWaiting atomic.Bool
	var syncingBatchID atomic.Int64
	var syncState atomic.Pointer[string]
	syncState.Store(new("setup"))
	shutdown := common.HeartbeatRoutineEvery(ctx, syncFlowHeartbeatInterval, func() string {
		// Must load Waiting after BatchID to avoid race saying we're waiting on currently processing batch
		sBatchID := syncingBatchID.Load()
		nBatchID := normalizingBatchID.Load()
		var nWaiting string
		if normalizeWaiting.Load() {
			nWaiting = " (W)"
		}
		return fmt.Sprintf(
			"currentSyncFlowNum:%d, totalRecordsSynced:%d, syncingBatchID:%d (%s), normalizingBatchID:%d%s",
			currentSyncFlowNum.Load(), totalRecordsSynced.Load(),
			sBatchID, *syncState.Load(), nBatchID, nWaiting,
		)
	})
	defer shutdown()

	reconnectAfterBatches, err := internal.PeerDBReconnectAfterBatches(ctx, config.Env)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}

	normDone := make(chan struct{})

	lastNormBatchID, err := getInitialNormalizeBatchID(
		ctx, logger, a.CatalogPool, config.Env, config.DestinationName, destinationType, config.FlowJobName,
	)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	if lastNormBatchID > 0 {
		normalizingBatchID.Store(lastNormBatchID)
	}
	lastSyncBatchID, err := getLastSyncBatchID(
		ctx, logger, a.CatalogPool, config.Env, config.DestinationName, destinationType, config.FlowJobName,
	)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	if lastSyncBatchID > lastNormBatchID {
		logger.Info("resuming normalize of batches synced before restart",
			slog.Int64("lastSyncBatchID", lastSyncBatchID), slog.Int64("lastNormBatchID", lastNormBatchID))
	}
	// Resume pending batches even if the source stays quiet after restart.
	progress := newSyncNormalizeProgress(lastSyncBatchID, lastNormBatchID)
	normBufferHours, err := internal.PeerDBNormalizeBufferHours(ctx, config.Env)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	idleTimeout := cdcIdleTimeout(int(options.IdleTimeoutSeconds))
	// normBufferSize allows _approximately_ normBufferHours delay between pull/sync and normalize
	// under normal steady operation where the batch hits idle timeout every time it will match the hours very closely
	// effective hours will be longer if pull is idling, or there are waits on big transactions,
	// or the sync interval is so small that start/stop overhead starts being visible
	// will be shorter if the batches hit the size limit rather than idle timeout
	normBufferSize := normBufferHours * 3600 / int64(idleTimeout.Seconds())
	// Normalize is always 1 batch behind, allow 2 to still run in parallel with pull-sync
	normBufferSize = max(normBufferSize, 2)

	normCtx, cancelNormCtx := context.WithCancel(internal.WithOperationContext(ctx, protos.FlowOperation_FLOW_OPERATION_NORMALIZE))
	defer cancelNormCtx()
	go func() {
		defer close(normDone)
		a.normalizeLoop(normCtx, logger, config, sourceType, progress, &normalizingBatchID, &normalizeWaiting)
	}()

	var syncErr error
	for ctx.Err() == nil {
		syncNum := currentSyncFlowNum.Add(1)
		logger.Info("executing sync flow", slog.Int64("count", int64(syncNum)))

		var syncResponse *model.SyncResponse
		if config.System == protos.TypeSystem_Q {
			syncResponse, syncErr = a.pullAndSync(ctx, config, sourceType, options, srcConn.(connectors.CDCPullConnector),
				progress, normBufferSize, idleTimeout, &syncingBatchID, &syncState)
		} else {
			syncResponse, syncErr = a.pullAndSyncPg(ctx, config, sourceType, options, srcConn.(connectors.CDCPullPgConnector),
				progress, normBufferSize, idleTimeout, &syncingBatchID, &syncState)
		}

		if syncErr != nil && ctx.Err() == nil {
			logger.Error("failed to sync records", slog.Any("error", syncErr))
			break
		}
		if syncResponse != nil {
			totalRecordsSynced.Add(syncResponse.NumRecordsSynced)
			logger.Info("synced records", slog.Int64("numRecordsSynced", syncResponse.NumRecordsSynced),
				slog.Int64("totalRecordsSynced", totalRecordsSynced.Load()))
			a.OtelManager.Metrics.RecordsSyncedGauge.Record(ctx, syncResponse.NumRecordsSynced)
			a.OtelManager.Metrics.RecordsSyncedCounter.Add(ctx, syncResponse.NumRecordsSynced)
		}
		if reconnectAfterBatches > 0 && syncNum >= reconnectAfterBatches {
			break
		}
	}

	syncState.Store(new("cleanup"))
	cancelNormCtx()
	<-normDone

	if shutDown.Load() {
		logger.Info("SyncFlow shutdown")
		return nil
	}
	if ctx.Err() != nil {
		logger.Info("SyncFlow canceled", slog.Any("error", ctx.Err()))
		return ctx.Err()
	}
	if syncErr != nil {
		logger.Error("SyncFlow failed", slog.Any("error", syncErr))
		return syncErr
	}
	logger.Info("SyncFlow returned")
	return nil
}

func (a *FlowableActivity) pullAndSync(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	sourceType protos.DBType,
	options *protos.SyncFlowOptions,
	srcConn connectors.CDCPullConnector,
	progress *syncNormalizeProgress,
	normBufferSize int64,
	idleTimeout time.Duration,
	syncingBatchID *atomic.Int64,
	syncWaiting *atomic.Pointer[string],
) (*model.SyncResponse, error) {
	var adaptStream func(stream *model.CDCStream[model.RecordItems]) (*model.CDCStream[model.RecordItems], error)
	if config.Script != "" {
		var onErr context.CancelCauseFunc
		ctx, onErr = context.WithCancelCause(ctx)
		adaptStream = func(stream *model.CDCStream[model.RecordItems]) (*model.CDCStream[model.RecordItems], error) {
			ls, err := utils.LoadScript(ctx, config.Script, utils.LuaPrintFn(func(s string) {
				a.Alerter.LogFlowInfo(ctx, config.FlowJobName, s)
			}))
			if err != nil {
				return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
			}
			if fn, ok := ls.Env.RawGetString("transformRecord").(*lua.LFunction); ok {
				return pua.AttachToCdcStream(ctx, ls, fn, stream, onErr), nil
			} else if fn, ok := ls.Env.RawGetString("transformRow").(*lua.LFunction); ok {
				return pua.AttachToCdcStream(ctx, ls, ls.NewFunction(func(ls *lua.LState) int {
					ud, _ := pua.LuaRecord.Check(ls, 1)
					for _, key := range []string{"old", "new"} {
						if row := ls.GetField(ud, key); row != lua.LNil {
							ls.Push(fn)
							ls.Push(row)
							ls.Call(1, 0)
						}
					}
					return 0
				}), stream, onErr), nil
			}
			return stream, nil
		}
	}
	return pullAndSyncCore(ctx, a, config, sourceType, options, srcConn,
		progress, normBufferSize, idleTimeout,
		syncingBatchID, syncWaiting, adaptStream,
		connectors.CDCPullConnector.PullRecords,
		connectors.CDCSyncConnector.SyncRecords)
}

func (a *FlowableActivity) pullAndSyncPg(
	ctx context.Context,
	config *protos.FlowConnectionConfigsCore,
	sourceType protos.DBType,
	options *protos.SyncFlowOptions,
	srcConn connectors.CDCPullPgConnector,
	progress *syncNormalizeProgress,
	normBufferSize int64,
	idleTimeout time.Duration,
	syncingBatchID *atomic.Int64,
	syncWaiting *atomic.Pointer[string],
) (*model.SyncResponse, error) {
	return pullAndSyncCore(ctx, a, config, sourceType, options, srcConn,
		progress, normBufferSize, idleTimeout,
		syncingBatchID, syncWaiting, nil,
		connectors.CDCPullPgConnector.PullPg,
		connectors.CDCSyncPgConnector.SyncPg)
}

// SetupQRepMetadataTables sets up the metadata tables for QReplication.
func (a *FlowableActivity) SetupQRepMetadataTables(ctx context.Context, config *protos.QRepConfig) error {
	conn, connClose, err := connectors.GetByNameAs[connectors.QRepSyncConnector](ctx, config.Env, a.CatalogPool, config.DestinationName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer connClose(ctx)

	if err := conn.SetupQRepMetadataTables(ctx, config); err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to setup metadata tables: %w", err))
	}

	return nil
}

func (a *FlowableActivity) InitializeQRepRun(ctx context.Context, config *protos.QRepConfig, runUUID string) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	return monitoring.RecordQRepRun(ctx, a.CatalogPool, config, runUUID, config.ParentMirrorName)
}

// GetQRepPartitions returns the partitions for a given QRepConfig.
func (a *FlowableActivity) GetQRepPartitions(ctx context.Context,
	config *protos.QRepConfig,
	last *protos.QRepPartition,
	runUUID string,
) (*protos.QRepParitionResult, error) {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "getting partitions for job"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), config.FlowJobName))
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.QRepPullConnectorCore](ctx, config.Env, a.CatalogPool, config.SourceName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get qrep pull connector: %w", err))
	}
	defer srcClose(ctx)

	partitioned := config.WatermarkColumn != ""
	if tableSizeEstimatorConn, ok := srcConn.(connectors.TableSizeEstimatorConnector); ok && partitioned {
		// expect estimate query execution to be fast, set a short timeout defensively to avoid blocking workflow
		timeoutCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if bytes, connErr := tableSizeEstimatorConn.GetTableSizeEstimatedBytes(timeoutCtx, config.WatermarkTable); connErr == nil {
			if bytes > 100<<30 { // 100 GiB
				msg := fmt.Sprintf("large table detected: %s (%s). Counting/partitioning queries for parallel "+
					"snapshotting may take minutes to hours to execute. This is normal for tables over 100 GiB.",
					config.WatermarkTable, utils.HumanReadableBytes(bytes))
				a.Alerter.LogFlowInfo(ctx, config.FlowJobName, msg)
			}
		} else {
			logger.Warn("failed to get estimated table size", slog.Any("error", connErr))
		}
	}

	partitions, err := srcConn.GetQRepPartitions(ctx, config, last)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, shared.WrapError("failed to get partitions from source", err))
	}
	if len(partitions) > 0 {
		shouldOffload, err := internal.PeerDBOffloadPartitionRanges(ctx, config.Env)
		if err != nil {
			return nil, fmt.Errorf("failed to read offload partition ranges setting: %w", err)
		}
		if shouldOffload && config.InitialCopyOnly {
			if err := connmetadata.OffloadPartitionRanges(
				ctx, a.CatalogPool, config.ParentMirrorName, runUUID, partitions,
			); err != nil {
				return nil, fmt.Errorf("failed to offload partition ranges: %w", err)
			}
		}
		if err := monitoring.RecordQRepPartitions(
			ctx,
			logger,
			a.CatalogPool,
			config,
			runUUID,
			partitions,
			config.ParentMirrorName,
		); err != nil {
			return nil, err
		}
	}

	a.Alerter.LogFlowInfo(ctx, config.FlowJobName, "obtained partitions for table "+config.WatermarkTable)

	return &protos.QRepParitionResult{
		Partitions: partitions,
	}, nil
}

func (a *FlowableActivity) ReplicateQRepPartitions(ctx context.Context,
	config *protos.QRepConfig,
	partitions *protos.QRepPartitionBatch,
	runUUID string,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "replicating partitions for job"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), config.FlowJobName))

	if err := monitoring.UpdateStartTimeForQRepRun(ctx, a.CatalogPool, runUUID); err != nil {
		return fmt.Errorf("failed to update start time for qrep run: %w", err)
	}

	numPartitions := len(partitions.Partitions)
	logger.Info("replicating partitions for batch",
		slog.String("table", config.WatermarkTable),
		slog.Int64("batchID", int64(partitions.BatchId)),
		slog.Int("totalPartitions", numPartitions))

	// only snapshots set it, standalone QRep mirrors don't
	sourceType, err := connectors.LoadPeerType(ctx, a.CatalogPool, config.SourceName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to load source peer type: %w", err))
	}
	config.SourceType = sourceType

	qRepPullCoreConn, qRepPullCoreClose, err := connectors.GetByNameAs[connectors.QRepPullConnectorCore](
		ctx, config.Env, a.CatalogPool, config.SourceName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get qrep source connector: %w", err))
	}
	defer qRepPullCoreClose(ctx)

	dstPeer, qRepSyncCoreConn, qRepSyncCoreClose, err := connectors.LoadPeerAndGetByNameAs[connectors.QRepSyncConnectorCore](
		ctx,
		config.Env,
		a.CatalogPool,
		config.DestinationName,
	)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get qrep destination connector: %w", err))
	}
	defer qRepSyncCoreClose(ctx)

	replicatePartitionFunc, err := initializeReplicatePartitionFunc(ctx, a, config, runUUID, dstPeer.Type, qRepPullCoreConn, qRepSyncCoreConn)
	if err != nil {
		logger.Error("failed to initialize replication method", slog.Any("error", err))
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}

	if err := connmetadata.RestoreOffloadedPartitionRanges(ctx, a.CatalogPool, runUUID, partitions.Partitions); err != nil {
		return fmt.Errorf("failed to rehydrate partition ranges: %w", err)
	}

	for i, partition := range partitions.Partitions {
		partLogger := log.With(logger,
			slog.Int64("batchID", int64(partitions.BatchId)),
			slog.String("partitionId", partition.PartitionId),
			slog.String("table", config.WatermarkTable),
			slog.Int("partitionNum", i+1),
			slog.Int("totalPartitions", numPartitions))

		startTime := time.Now()
		partLogger.Info(fmt.Sprintf("start replicating partition %d/%d of table %s", i+1, numPartitions, config.WatermarkTable))

		if err := replicatePartitionFunc(partition); err != nil {
			partLogger.Error(fmt.Sprintf("failed to replicate partition %d/%d of table %s", i+1, numPartitions, config.WatermarkTable),
				slog.Any("error", err))
			return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
		}

		partLogger.Info(fmt.Sprintf("finished replicating partition %d/%d of table %s", i+1, numPartitions, config.WatermarkTable),
			slog.Time("startTime", startTime),
			slog.Time("finishTime", time.Now()))
	}

	a.Alerter.LogFlowInfo(
		ctx,
		config.FlowJobName,
		fmt.Sprintf("replicated %d partitions to destination for table %s", numPartitions, config.DestinationTableIdentifier),
	)
	return nil
}

func initializeReplicatePartitionFunc(
	ctx context.Context,
	a *FlowableActivity,
	config *protos.QRepConfig,
	runUUID string,
	dstType protos.DBType,
	qRepPullCoreConn connectors.QRepPullConnectorCore,
	qRepSyncCoreConn connectors.QRepSyncConnectorCore,
) (func(partition *protos.QRepPartition) error, error) {
	// Postgres-to-Postgres COPY optimization
	if srcConn, ok := qRepPullCoreConn.(*connpostgres.PostgresConnector); ok {
		switch config.System {
		case protos.TypeSystem_PG:
			destConn, ok := qRepSyncCoreConn.(*connpostgres.PostgresConnector)
			if !ok {
				return nil, fmt.Errorf("destination connector is not PostgresConnector, got %T", qRepSyncCoreConn)
			}
			return func(partition *protos.QRepPartition) error {
				read, write := connpostgres.NewPgCopyPipe()
				return replicateQRepPartition(ctx, a, srcConn, destConn, dstType, config, partition, runUUID, write, read,
					(*connpostgres.PostgresConnector).PullPgQRepRecords,
					(*connpostgres.PostgresConnector).SyncPgQRepRecords,
				)
			}, nil
		case protos.TypeSystem_Q:
			// fall through to generic handling below
		default:
			return nil, fmt.Errorf("unknown type system %d", config.System)
		}
	}

	// Generic record/object-based replication
	switch srcConn := qRepPullCoreConn.(type) {
	case connectors.QRepPullConnector:
		destConn, ok := qRepSyncCoreConn.(connectors.QRepSyncConnector)
		if !ok {
			return nil, fmt.Errorf("destination connector is not QRepSyncConnector, got %T", qRepSyncCoreConn)
		}

		// Load optional Lua transformRow script for row-level transforms
		var luaScript *lua.LFunction
		var luaState *lua.LState
		if config.Script != "" {
			ls, err := utils.LoadScript(ctx, config.Script, utils.LuaPrintFn(func(s string) {
				a.Alerter.LogFlowInfo(ctx, config.FlowJobName, s)
			}))
			if err != nil {
				return nil, err
			}
			if fn, ok := ls.Env.RawGetString("transformRow").(*lua.LFunction); ok {
				luaScript = fn
				luaState = ls
			}
		}

		return func(partition *protos.QRepPartition) error {
			stream := model.NewQRecordStream(shared.QRepChannelSize)
			outstream := stream

			if luaScript != nil {
				outstream = pua.AttachToStream(luaState, luaScript, stream)
			}

			return replicateQRepPartition(ctx, a, srcConn, destConn, dstType, config, partition, runUUID, stream, outstream,
				connectors.QRepPullConnector.PullQRepRecords,
				connectors.QRepSyncConnector.SyncQRepRecords,
			)
		}, nil
	case connectors.QRepPullObjectsConnector:
		destConn, ok := qRepSyncCoreConn.(connectors.QRepSyncObjectsConnector)
		if !ok {
			return nil, fmt.Errorf("destination connector is not QRepSyncObjectsConnector, got %T", qRepSyncCoreConn)
		}

		return func(partition *protos.QRepPartition) error {
			stream := model.NewQObjectStream(shared.QRepChannelSize)
			return replicateQRepPartition(ctx, a, srcConn, destConn, dstType, config, partition, runUUID, stream, stream,
				connectors.QRepPullObjectsConnector.PullQRepObjects,
				connectors.QRepSyncObjectsConnector.SyncQRepObjects,
			)
		}, nil
	default:
		return nil, fmt.Errorf("unsupported QRepSyncConnectorCore type %T", qRepPullCoreConn)
	}
}

// MarkQRepRunFailed records a qrep workflow failure against its run in peerdb_stats.qrep_runs
// so the run is excluded from the initial load summary instead of showing as in progress forever.
func (a *FlowableActivity) MarkQRepRunFailed(ctx context.Context, config *protos.QRepConfig,
	runUUID string,
) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	return monitoring.MarkQRepRunFailed(ctx, a.CatalogPool, runUUID)
}

func (a *FlowableActivity) ConsolidateQRepPartitions(ctx context.Context, config *protos.QRepConfig,
	runUUID string,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "consolidating partitions for job"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.QRepConsolidateConnector](
		ctx, config.Env, a.CatalogPool, config.DestinationName)
	if errors.Is(err, errors.ErrUnsupported) {
		return monitoring.UpdateEndTimeForQRepRun(ctx, a.CatalogPool, runUUID)
	} else if err != nil {
		return err
	}
	defer dstClose(ctx)

	if err := dstConn.ConsolidateQRepPartitions(ctx, config); err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}

	return monitoring.UpdateEndTimeForQRepRun(ctx, a.CatalogPool, runUUID)
}

func (a *FlowableActivity) CleanupQRepFlow(ctx context.Context, config *protos.QRepConfig) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.QRepConsolidateConnector](
		ctx, config.Env, a.CatalogPool, config.DestinationName)
	if errors.Is(err, errors.ErrUnsupported) {
		return nil
	} else if err != nil {
		return a.Alerter.LogFlowError(ctx, config.FlowJobName, err)
	}
	defer dstClose(ctx)

	return dstConn.CleanupQRepFlow(ctx, config)
}

func (a *FlowableActivity) DropFlowSource(ctx context.Context, req *protos.DropFlowActivityInput) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, req.FlowJobName)
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.CDCPullConnectorCore](ctx, nil, a.CatalogPool, req.PeerName)
	if err != nil {
		if _, ok := errors.AsType[*exceptions.NotFoundError](err); ok {
			logger := internal.LoggerFromCtx(ctx)
			logger.Warn("peer missing, skipping", slog.String("peer", req.PeerName))
			return nil
		}
		if _, ok := errors.AsType[*exceptions.AuthError](err); ok {
			logger := internal.LoggerFromCtx(ctx)
			logger.Warn("auth error, skipping to avoid triggering security tools", slog.String("peer", req.PeerName))
			return nil
		}
		return a.Alerter.LogFlowError(ctx, req.FlowJobName,
			exceptions.NewDropFlowError(fmt.Errorf("[DropFlowSource] failed to get source connector: %w", err)),
		)
	}
	defer srcClose(ctx)

	if err := srcConn.PullFlowCleanup(ctx, req.FlowJobName); err != nil {
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			a.Alerter.LogFlowWarning(ctx, req.FlowJobName, fmt.Errorf("[DropFlowSource] hostname not found, skipping: %w", err))
			return nil
		} else {
			pullCleanupErr := exceptions.NewDropFlowError(fmt.Errorf("[DropFlowSource] failed to clean up source: %w", err))
			if !shared.IsSQLStateError(err, pgerrcode.ObjectInUse) {
				// don't alert when PID active
				_ = a.Alerter.LogFlowError(ctx, req.FlowJobName, pullCleanupErr)
			}
			return pullCleanupErr
		}
	}

	a.Alerter.LogFlowInfo(ctx, req.FlowJobName, "Cleaned up source peer replication objects.")

	return nil
}

func (a *FlowableActivity) DropFlowDestination(ctx context.Context, req *protos.DropFlowActivityInput) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, req.FlowJobName)
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.CDCSyncConnector](ctx, nil, a.CatalogPool, req.PeerName)
	if err != nil {
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			a.Alerter.LogFlowWarning(ctx, req.FlowJobName, fmt.Errorf("[DropFlowDestination] hostname not found, skipping: %w", err))
			return nil
		} else {
			if _, ok := errors.AsType[*exceptions.NotFoundError](err); ok {
				logger := internal.LoggerFromCtx(ctx)
				logger.Warn("peer missing, skipping", slog.String("peer", req.PeerName))
				return nil
			}
			return a.Alerter.LogFlowError(ctx, req.FlowJobName,
				exceptions.NewDropFlowError(fmt.Errorf("[DropFlowDestination] failed to get destination connector: %w", err)),
			)
		}
	}
	defer dstClose(ctx)

	if err := dstConn.SyncFlowCleanup(ctx, req.FlowJobName); err != nil {
		return a.Alerter.LogFlowError(ctx, req.FlowJobName,
			exceptions.NewDropFlowError(fmt.Errorf("[DropFlowDestination] failed to clean up destination: %w", err)),
		)
	}

	a.Alerter.LogFlowInfo(ctx, req.FlowJobName,
		"Cleaned up destination peer replication objects. Any metadata storage has been dropped.")

	return nil
}

func (a *FlowableActivity) SendWALHeartbeat(ctx context.Context) error {
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("scheduledTask", "SendWALHeartbeat"))
	walHeartbeatEnabled, err := internal.PeerDBEnableWALHeartbeat(ctx, nil)
	if err != nil {
		logger.Warn("unable to fetch wal heartbeat config, skipping wal heartbeat send", slog.Any("error", err))
		return err
	}
	if !walHeartbeatEnabled {
		logger.Info("wal heartbeat is disabled")
		return nil
	}
	walHeartbeatStatement, err := internal.PeerDBWALHeartbeatQuery(ctx, nil)
	if err != nil {
		logger.Warn("unable to fetch wal heartbeat config, skipping wal heartbeat send", slog.Any("error", err))
		return err
	}

	pgPeers, err := a.getPostgresPeerConfigs(ctx)
	if err != nil {
		logger.Warn("unable to fetch peers, skipping wal heartbeat send", slog.Any("error", err))
		return err
	}

	// run above command for each Postgres peer
	for _, pgPeer := range pgPeers {
		if err := ctx.Err(); err != nil {
			return err
		}

		func() {
			pgConfig := pgPeer.GetPostgresConfig()
			pgConn, peerErr := connpostgres.NewPostgresConnector(ctx, nil, pgConfig)
			if peerErr != nil {
				logger.Error("error creating connector for postgres peer",
					slog.String("peer", pgPeer.Name), slog.String("host", pgConfig.Host), slog.Any("error", err))
				return
			}
			defer pgConn.Close()
			if cmdErr := pgConn.ExecuteCommand(ctx, walHeartbeatStatement); cmdErr != nil {
				logger.Warn("could not send wal heartbeat to peer", slog.String("peer", pgPeer.Name), slog.Any("error", cmdErr))
			}
			logger.Info("sent wal heartbeat", slog.String("peer", pgPeer.Name))
		}()
	}

	return nil
}

func (a *FlowableActivity) ScheduledTasks(ctx context.Context) error {
	logger := internal.LoggerFromCtx(ctx)
	logger.Info("Starting scheduled tasks")
	defer common.Interval(ctx, 20*time.Second, func() {
		activity.RecordHeartbeat(ctx, "Running scheduled tasks")
	})()
	wrapWithLog := func(name string, fn func() error) func() {
		return func() {
			now := time.Now()
			logger.Info(name + " starting")
			if err := fn(); err != nil {
				logger.Error(name+" failed", slog.Any("error", err))
			}
			logger.Info(name+" completed", slog.Duration("duration", time.Since(now)))
		}
	}
	defer common.Interval(ctx, 10*time.Minute, wrapWithLog("SendWALHeartbeat", func() error {
		return a.SendWALHeartbeat(ctx)
	}))()
	defer common.Interval(ctx, 1*time.Minute, wrapWithLog("RecordMetricsCritical", func() error {
		timeoutCtx, cancelFunc := context.WithTimeout(ctx, 50*time.Second)
		defer cancelFunc()
		return a.RecordMetricsCritical(timeoutCtx)
	}))()
	defer common.Interval(ctx, 2*time.Minute, wrapWithLog("RecordMetricsAggregates", func() error {
		if enabled, err := internal.PeerDBMetricsRecordAggregatesEnabled(ctx, nil); err == nil && enabled {
			return a.RecordMetricsAggregates(ctx)
		}
		logger.Info("metrics aggregates recording is disabled")
		return nil
	}))()
	defer common.Interval(ctx, 1*time.Hour, wrapWithLog("LogFlowConfigs", func() error {
		flowConfigsForLogging, err := telemetry.GetFlowConfigLogEntries(ctx, a.CatalogPool)
		if err != nil {
			return err
		}
		flowEntriesByPeer := make(map[string][]*telemetry.FlowConfigLogEntry, len(flowConfigsForLogging))
		for i := range flowConfigsForLogging {
			entry := &flowConfigsForLogging[i]
			flowEntriesByPeer[entry.FlowConfig.SourcePeerName] = append(flowEntriesByPeer[entry.FlowConfig.SourcePeerName], entry)
		}
		peers, err := connectors.LoadPeers(ctx, a.CatalogPool, slices.Collect(maps.Keys(flowEntriesByPeer)))
		if err != nil {
			return fmt.Errorf("failed to load source peers: %w", err)
		}
		for _, peer := range peers {
			peerFlowEntries := flowEntriesByPeer[peer.Name]

			flowNames := make([]string, 0, len(peerFlowEntries))
			for _, entry := range peerFlowEntries {
				flowNames = append(flowNames, entry.FlowConfig.FlowName)
			}

			version, variant, topology, replicationMechanismInUseByFlow := a.getRuntimeInfo(ctx, peer, flowNames)
			telemetry.LogPeerInfo(ctx, peer, version, variant, topology)
			for _, entry := range peerFlowEntries {
				entry.FlowConfig.ReplicationMechanismInUse = replicationMechanismInUseByFlow[entry.FlowConfig.FlowName]
				if peer.Type == protos.DBType_POSTGRES {
					if enabled, err := internal.PeerDBPostgresEnableFailoverSlots(ctx, entry.Env); err == nil {
						entry.FlowConfig.FailoverSlotsEnabled = &enabled
					}
				}
			}
		}
		telemetry.LogFlowConfigs(ctx, flowConfigsForLogging)
		return nil
	}))()
	defer common.Interval(ctx, 1*time.Minute, wrapWithLog("RecordSlotSizes", func() error {
		return a.RecordSlotSizes(ctx)
	}))()
	<-ctx.Done()
	logger.Info("Stopping scheduled tasks due to context done", slog.Any("error", ctx.Err()))
	return nil
}

func (a *FlowableActivity) getRuntimeInfo(
	ctx context.Context,
	peer *protos.Peer,
	flowNames []string,
) (string, string, string, map[string]string) {
	logger := internal.LoggerFromCtx(ctx)
	version := "N/A"
	variant := "N/A"
	topology := "N/A"
	replicationMechanismInUseByFlow := make(map[string]string, len(flowNames))

	conn, err := connectors.GetConnector(ctx, nil, peer)
	if err != nil {
		logger.Error("failed to create connector for source peer info", slog.String("peer", peer.Name), slog.Any("error", err))
		return version, variant, topology, replicationMechanismInUseByFlow
	}
	defer conn.Close()

	if vc, ok := conn.(connectors.GetVersionConnector); ok {
		if v, err := vc.GetVersion(ctx); err != nil {
			logger.Error("failed to get version",
				slog.String("peer", peer.Name), slog.Any("error", err))
		} else {
			version = v
		}
	}
	if dvc, ok := conn.(connectors.DatabaseVariantConnector); ok {
		if v, err := dvc.GetDatabaseVariant(ctx); err != nil {
			logger.Error("failed to get database variant",
				slog.String("peer", peer.Name), slog.Any("error", err))
		} else {
			variant = v.String()
		}
	}
	if tc, ok := conn.(connectors.TopologyTypeConnector); ok {
		if t, err := tc.GetTopologyType(ctx); err != nil {
			logger.Error("failed to get topology type",
				slog.String("peer", peer.Name), slog.Any("error", err))
		} else {
			topology = t
		}
	}
	if rmc, ok := conn.(connectors.ReplicationMechanismInUseConnector); ok {
		for _, flowName := range flowNames {
			mechanismInUse, err := rmc.GetReplicationMechanismInUse(ctx, flowName)
			if err != nil {
				logger.Error("failed to get replication mechanism in use",
					slog.String("peer", peer.Name),
					slog.String("flowName", flowName),
					slog.Any("error", err))
				continue
			}
			replicationMechanismInUseByFlow[flowName] = mechanismInUse
		}
	}

	return version, variant, topology, replicationMechanismInUseByFlow
}

type flowInformation struct {
	config     *protos.FlowConnectionConfigsCore
	updatedAt  time.Time
	workflowID string
}

type metricsFlowMetadata struct {
	updatedAt             time.Time
	config                *protos.FlowConnectionConfigsCore
	sourcePeerConfig      *protos.Peer
	destinationPeerConfig *protos.Peer
	tags                  map[string]string
	name                  string
	workflowID            string
	sourcePeerName        string
	destinationPeerName   string
	status                protos.FlowStatus
	sourcePeerType        protos.DBType
	destinationPeerType   protos.DBType
}

func (m *metricsFlowMetadata) toFlowContextMetadata() *protos.FlowContextMetadata {
	return &protos.FlowContextMetadata{
		Source: &protos.PeerContextMetadata{
			Name:     m.sourcePeerName,
			Type:     m.sourcePeerType,
			Hostname: getPeerHostName(m.sourcePeerType, m.sourcePeerConfig),
		},
		Destination: &protos.PeerContextMetadata{
			Name:     m.destinationPeerName,
			Type:     m.destinationPeerType,
			Hostname: getPeerHostName(m.destinationPeerType, m.destinationPeerConfig),
		},
		FlowName: m.config.FlowJobName,
		Status:   m.status,
		Tags:     m.tags,
	}
}

func (a *FlowableActivity) RecordMetricsAggregates(ctx context.Context) error {
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("scheduledTask", "RecordMetricsAggregates"))
	logger.Info("Started RecordMetricsAggregates")
	flows, err := a.getFlowsForMetrics(ctx)
	if err != nil {
		logger.Error("Failed to get flows for metrics", slog.Any("error", err))
		return err
	}
	flowsMap := make(map[string]*metricsFlowMetadata, len(flows))
	flowNames := make([]string, 0, len(flows))
	for idx := range flows {
		flowsMap[flows[idx].name] = &flows[idx]
		flowNames = append(flowNames, flows[idx].name)
	}
	rows, err := a.CatalogPool.Query(ctx, `
		SELECT
			destination_table_name,
			inserts_count,
			updates_count,
			deletes_count,
			flow_name
		FROM peerdb_stats.cdc_table_aggregate_counts
		WHERE flow_name = ANY($1)
		ORDER BY flow_name, destination_table_name`, flowNames)
	if err != nil {
		return fmt.Errorf("failed to query cdc table total counts: %w", err)
	}

	var scannedFlow string
	var tableName string
	operationValueMapping := [3]struct {
		op    string
		count int64
	}{
		{op: otel_metrics.RecordOperationTypeInsert},
		{op: otel_metrics.RecordOperationTypeUpdate},
		{op: otel_metrics.RecordOperationTypeDelete},
	}

	if _, err = pgx.ForEachRow(rows, []any{
		&tableName,
		&operationValueMapping[0].count,
		&operationValueMapping[1].count,
		&operationValueMapping[2].count,
		&scannedFlow,
	}, func() error {
		if flowData, ok := flowsMap[scannedFlow]; ok {
			eCtx := context.WithValue(ctx, internal.FlowMetadataKey, flowData.toFlowContextMetadata())
			for _, opAndValue := range operationValueMapping {
				a.OtelManager.Metrics.RecordsSyncedPerTableGauge.Record(eCtx, opAndValue.count, metric.WithAttributeSet(attribute.NewSet(
					attribute.String(otel_metrics.FlowNameKey, scannedFlow),
					attribute.String(otel_metrics.DestinationTableNameKey, tableName),
					attribute.String(otel_metrics.RecordOperationTypeKey, opAndValue.op),
				)))
			}
		} else {
			logger.Error("Flow not found for metrics",
				slog.String("flow", scannedFlow), slog.String("tableName", tableName))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("failed to iterate over cdc table total counts: %w", err)
	}

	return nil
}

func (a *FlowableActivity) RecordMetricsCritical(ctx context.Context) error {
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("scheduledTask", "RecordMetricsCritical"))
	logger.Info("Started RecordMetricsCritical")

	maintenanceEnabled, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil)
	instanceStatus := otel_metrics.InstanceStatusReady
	if err != nil {
		logger.Error("Failed to get maintenance mode status", slog.Any("error", err))
		instanceStatus = otel_metrics.InstanceStatusUnknown
	}
	if maintenanceEnabled {
		instanceStatus = otel_metrics.InstanceStatusMaintenance
	}
	logger.Info("Emitting Instance Status")
	a.OtelManager.Metrics.InstanceStatusGauge.Record(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String(otel_metrics.InstanceStatusKey, instanceStatus),
		attribute.String(otel_metrics.PeerDBVersionKey, internal.PeerDBVersionShaShort()),
		attribute.String(otel_metrics.DeploymentVersionKey, internal.PeerDBDeploymentVersion()),
	)))
	logger.Info("Querying for flows and statuses to emit metrics")
	queryCtx, cancelFunc := context.WithTimeout(ctx, 20*time.Second)
	defer cancelFunc()
	infos, err := a.getFlowsForMetrics(queryCtx)
	if err != nil {
		return err
	}
	logger.Info("Emitting metrics for flows", slog.Int("flows", len(infos)))
	activeFlows := make([]metricsFlowMetadata, 0, len(infos))
	currentTime := time.Now()
	for idx := range infos {
		info := &infos[idx]
		ctx := context.WithValue(ctx, internal.FlowMetadataKey, info.toFlowContextMetadata())
		_, isActive := activeFlowStatuses[info.status]
		if isActive {
			activeFlows = append(activeFlows, *info)
		}
		a.OtelManager.Metrics.SyncedTablesGauge.Record(ctx, int64(len(info.config.TableMappings)))
		a.OtelManager.Metrics.FlowStatusGauge.Record(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
			attribute.String(otel_metrics.FlowStatusKey, info.status.String()),
			attribute.Bool(otel_metrics.IsFlowActiveKey, isActive),
		)))
		a.OtelManager.Metrics.DurationSinceLastFlowUpdateGauge.Record(ctx, int64(currentTime.Sub(info.updatedAt).Seconds()),
			metric.WithAttributeSet(attribute.NewSet(
				attribute.String(otel_metrics.FlowStatusKey, info.status.String()),
			)))
	}
	logger.Info("Finished emitting Instance and Flow Status", slog.Int("flows", len(infos)))
	var totalCpuLimit float64
	if cpuLimitStr, ok := os.LookupEnv("CURRENT_CONTAINER_CPU_LIMIT"); ok {
		totalCpuLimit, err = strconv.ParseFloat(cpuLimitStr, 64)
		if err != nil {
			logger.Error("Failed to parse CPU limit", slog.Any("error", err), slog.String("cpuLimit", cpuLimitStr))
		}
	}

	var totalMemoryLimit float64
	if memLimitStr, ok := os.LookupEnv("CURRENT_CONTAINER_MEMORY_LIMIT"); ok {
		totalMemoryLimit, err = strconv.ParseFloat(memLimitStr, 64)
		if err != nil {
			logger.Error("Failed to parse Memory limit", slog.Any("error", err), slog.String("memLimit", memLimitStr))
		}
	}

	var workloadTotalReplicaCount int
	if workloadTotalReplicaCountStr, ok := os.LookupEnv("CURRENT_WORKLOAD_TOTAL_REPLICAS"); ok {
		workloadTotalReplicaCount, err = strconv.Atoi(workloadTotalReplicaCountStr)
		if err != nil {
			logger.Error("Failed to parse workloadTotalReplicaCount",
				slog.Any("error", err), slog.String("workloadTotalReplicaCount", workloadTotalReplicaCountStr))
		}
	}

	logger.Info("Emitting Workload Compute information")
	a.OtelManager.Metrics.TotalCPULimitsGauge.Record(ctx, totalCpuLimit)
	a.OtelManager.Metrics.TotalMemoryLimitsGauge.Record(ctx, totalMemoryLimit)
	a.OtelManager.Metrics.WorkloadTotalReplicasGauge.Record(ctx, int64(workloadTotalReplicaCount))
	logger.Info("Finished emitting Workload Compute information")
	logger.Info("Emitting Active Flow Info", slog.Int("flows", len(activeFlows)))
	a.OtelManager.Metrics.ActiveFlowsGauge.Record(ctx, int64(len(activeFlows)))
	if activeFlowCount := len(activeFlows); activeFlowCount > 0 {
		activeFlowCpuLimit := totalCpuLimit / float64(activeFlowCount)
		activeFlowMemoryLimit := totalMemoryLimit / float64(activeFlowCount)
		if activeFlowCpuLimit > 0 || activeFlowMemoryLimit > 0 {
			for idx := range activeFlows {
				ctx := context.WithValue(ctx, internal.FlowMetadataKey, activeFlows[idx].toFlowContextMetadata())
				if activeFlowMemoryLimit > 0 {
					a.OtelManager.Metrics.MemoryLimitsPerActiveFlowGauge.Record(ctx, activeFlowMemoryLimit)
				}
				if activeFlowCpuLimit > 0 {
					a.OtelManager.Metrics.CPULimitsPerActiveFlowGauge.Record(ctx, activeFlowCpuLimit)
				}
			}
		}
	}
	logger.Info("Finished emitting Active Flow Info", slog.Int("flows", len(activeFlows)))
	logger.Info("Finished RecordMetricsCritical")
	return nil
}

func (a *FlowableActivity) getFlowsForMetrics(ctx context.Context) ([]metricsFlowMetadata, error) {
	logger := internal.LoggerFromCtx(ctx)
	rows, err := a.CatalogPool.Query(ctx,
		`
			SELECT DISTINCT ON (f.name)
				f.name AS flow_name,
				f.status AS status,
				f.config_proto AS config_proto,
				f.workflow_id AS workflow_id,
				f.updated_at AS updated_at,
				f.tags AS tags,
				COALESCE(sp.name, '') AS source_peer_name,
				COALESCE(sp.type, 0) AS source_peer_type,
				COALESCE(dp.name, '') AS destination_peer_name,
				COALESCE(dp.type, 0) AS destination_peer_type,
				COALESCE(sp.options, '') AS source_peer_config_proto,
				COALESCE(dp.options, '') AS destination_peer_config_proto,
				sp.enc_key_id AS source_enc_key_id,
				dp.enc_key_id AS destination_enc_key_id
			FROM
				flows f
			LEFT JOIN peers sp ON f.source_peer = sp.id
			LEFT JOIN peers dp ON f.destination_peer = dp.id
		`)
	if err != nil {
		logger.Error("failed to query all flows", slog.Any("error", err))
		return nil, fmt.Errorf("failed to query all flows for metrics: %w", err)
	}

	infos, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (metricsFlowMetadata, error) {
		f := metricsFlowMetadata{
			config: &protos.FlowConnectionConfigsCore{},
		}
		var configProto []byte
		var sourcePeerConfig []byte
		var sourceEncKeyID string
		var destinationPeerConfig []byte
		var destinationEncKeyID string
		if err := rows.Scan(
			&f.name,
			&f.status,
			&configProto,
			&f.workflowID,
			&f.updatedAt,
			&f.tags,
			&f.sourcePeerName,
			&f.sourcePeerType,
			&f.destinationPeerName,
			&f.destinationPeerType,
			&sourcePeerConfig,
			&destinationPeerConfig,
			&sourceEncKeyID,
			&destinationEncKeyID,
		); err != nil {
			return metricsFlowMetadata{}, fmt.Errorf("failed to scan row: %w", err)
		}
		if f.sourcePeerName == "" || f.destinationPeerName == "" {
			logger.Error("flow has missing peer information", slog.String("flow_name", f.name))
			return metricsFlowMetadata{},
				a.Alerter.LogFlowError(ctx, f.name,
					exceptions.NewRecordMetricsError(fmt.Errorf("flow has missing peer information %s", f.name)))
		}
		if err := proto.Unmarshal(configProto, f.config); err != nil {
			return metricsFlowMetadata{}, err
		}
		config, err := connectors.BuildPeerConfig(ctx, sourceEncKeyID, sourcePeerConfig, f.sourcePeerName, f.sourcePeerType)
		if err != nil {
			return metricsFlowMetadata{}, err
		}
		f.sourcePeerConfig = config
		config, err = connectors.BuildPeerConfig(ctx, destinationEncKeyID, destinationPeerConfig, f.destinationPeerName, f.destinationPeerType)
		if err != nil {
			return metricsFlowMetadata{}, err
		}
		f.destinationPeerConfig = config
		return f, nil
	})
	if err != nil {
		logger.Error("failed to collect rows", slog.Any("error", err))
		return nil, fmt.Errorf("failed to collect rows for metrics: %w", err)
	}
	return infos, nil
}

func (a *FlowableActivity) RecordSlotSizes(ctx context.Context) error {
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String("scheduledTask", "RecordSlotSizes"))
	logger.Info("Recording Slot Information")
	slotMetricGauges := otel_metrics.SlotMetricGauges{}
	slotMetricGauges.SlotLagGauge = a.OtelManager.Metrics.SlotLagGauge
	slotMetricGauges.RestartLSNGauge = a.OtelManager.Metrics.RestartLSNGauge
	slotMetricGauges.ConfirmedFlushLSNGauge = a.OtelManager.Metrics.ConfirmedFlushLSNGauge
	slotMetricGauges.SentLSNGauge = a.OtelManager.Metrics.SentLSNGauge
	slotMetricGauges.CurrentWalLSNGauge = a.OtelManager.Metrics.CurrentWalLSNGauge
	slotMetricGauges.RestartToConfirmedMBGauge = a.OtelManager.Metrics.RestartToConfirmedMBGauge
	slotMetricGauges.ConfirmedToCurrentMBGauge = a.OtelManager.Metrics.ConfirmedToCurrentMBGauge
	slotMetricGauges.SafeWalSizeGauge = a.OtelManager.Metrics.SafeWalSizeGauge
	slotMetricGauges.LogSpace = a.OtelManager.Metrics.LogSpace
	slotMetricGauges.SlotActiveGauge = a.OtelManager.Metrics.SlotActiveGauge
	slotMetricGauges.WalSenderStateGauge = a.OtelManager.Metrics.WalSenderStateGauge
	slotMetricGauges.WalStatusGauge = a.OtelManager.Metrics.WalStatusGauge
	slotMetricGauges.LogicalDecodingWorkMemGauge = a.OtelManager.Metrics.LogicalDecodingWorkMemGauge
	slotMetricGauges.StatsResetGauge = a.OtelManager.Metrics.StatsResetGauge
	slotMetricGauges.SpillTxnsGauge = a.OtelManager.Metrics.SpillTxnsGauge
	slotMetricGauges.SpillCountGauge = a.OtelManager.Metrics.SpillCountGauge
	slotMetricGauges.SpillBytesGauge = a.OtelManager.Metrics.SpillBytesGauge
	slotMetricGauges.OpenConnectionsGauge = a.OtelManager.Metrics.OpenConnectionsGauge
	slotMetricGauges.OpenReplicationConnectionsGauge = a.OtelManager.Metrics.OpenReplicationConnectionsGauge
	slotMetricGauges.IntervalSinceLastNormalizeGauge = a.OtelManager.Metrics.IntervalSinceLastNormalizeGauge

	logger.Info("Querying for flows to emit slot metrics")
	rows, err := a.CatalogPool.Query(ctx,
		"SELECT DISTINCT ON (name) name, config_proto, workflow_id, updated_at FROM flows WHERE query_string IS NULL")
	if err != nil {
		logger.Error("failed to query all flows", slog.Any("error", err))
		return fmt.Errorf("failed to query all flows for metrics: %w", err)
	}

	infos, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (flowInformation, error) {
		var flowName string
		var configProto []byte
		var workflowID string
		var updatedAt time.Time
		if err := rows.Scan(&flowName, &configProto, &workflowID, &updatedAt); err != nil {
			return flowInformation{}, err
		}

		var config protos.FlowConnectionConfigsCore
		if err := proto.Unmarshal(configProto, &config); err != nil {
			return flowInformation{}, err
		}

		return flowInformation{
			config:     &config,
			workflowID: workflowID,
			updatedAt:  updatedAt,
		}, nil
	})
	if err != nil {
		logger.Error("failed to process result of all flows", slog.Any("error", err))
		return fmt.Errorf("failed to process result of all flows for metrics: %w", err)
	}

	normalizeLagCtx, normalizeLagCancel := context.WithTimeout(ctx, 10*time.Second)
	normalizeLagByFlow, qryErr := monitoring.GetPendingNormalizeLagByFlow(normalizeLagCtx, a.CatalogPool)
	normalizeLagCancel()
	if qryErr != nil {
		logger.Error("Failed to query normalize lag", slog.Any("error", qryErr))
	}

	logger.Info("Recording slot size and emitting log retention where applicable", slog.Int("flows", len(infos)))
	for _, info := range infos {
		if err := ctx.Err(); err != nil {
			return err
		}
		timeoutCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		if err := a.recordSlotInformation(timeoutCtx, info, slotMetricGauges); err != nil {
			logger.Error("Failed to record slot information", slog.Any("error", err))
		}
		if err := a.emitLogRetentionHours(timeoutCtx, info, a.OtelManager.Metrics.LogRetentionGauge); err != nil {
			logger.Error("Failed to emit log retention hours", slog.Any("error", err))
		}
		cancel()

		if qryErr == nil {
			flowName := info.config.FlowJobName
			lagMicroseconds := normalizeLagByFlow[flowName] // record 0 as the lag if the flow is not in the map
			a.OtelManager.Metrics.NormalizeLagGauge.Record(ctx, lagMicroseconds, metric.WithAttributeSet(attribute.NewSet(
				attribute.String(otel_metrics.FlowNameKey, flowName),
			)))
		}
	}
	logger.Info("Finished emitting Slot Information", slog.Int("flows", len(infos)))

	return nil
}

func (a *FlowableActivity) recordSlotInformation(
	ctx context.Context,
	info flowInformation,
	slotMetricGauges otel_metrics.SlotMetricGauges,
) error {
	logger := internal.LoggerFromCtx(ctx)
	flowMetadata, err := a.GetFlowMetadata(ctx, &protos.FlowContextMetadataInput{
		FlowName:           info.config.FlowJobName,
		SourceName:         info.config.SourceName,
		DestinationName:    info.config.DestinationName,
		FetchSourceVariant: true,
	})
	if err != nil {
		logger.Error("Failed to get flow metadata", slog.Any("error", err))
		return err
	}

	if flowMetadata.Source.Type != protos.DBType_POSTGRES {
		return nil
	}

	ctx = context.WithValue(ctx, internal.FlowMetadataKey, flowMetadata)
	srcConn, srcClose, err := connectors.GetPostgresConnectorByName(ctx, nil, a.CatalogPool, info.config.SourceName)
	if err != nil {
		if !errors.Is(err, errors.ErrUnsupported) {
			logger.Error("Failed to create connector to handle slot info", slog.Any("error", err))
		}
		return err
	}
	defer srcClose(ctx)

	slotName := connpostgres.GetSlotName(info.config.FlowJobName, info.config.ReplicationSlotName)
	peerName := info.config.SourceName

	if err := srcConn.HandleSlotInfo(ctx, a.Alerter, a.CatalogPool, &alerting.AlertKeys{
		FlowName: info.config.FlowJobName,
		PeerName: peerName,
		SlotName: slotName,
	}, slotMetricGauges); err != nil {
		logger.Error("Failed to handle slot info", slog.Any("error", err))
	}

	return nil
}

func (a *FlowableActivity) emitLogRetentionHours(
	ctx context.Context,
	info flowInformation,
	logRetentionGauge metric.Float64Gauge,
) error {
	logger := internal.LoggerFromCtx(ctx)
	flowMetadata, err := a.GetFlowMetadata(ctx, &protos.FlowContextMetadataInput{
		FlowName:           info.config.FlowJobName,
		SourceName:         info.config.SourceName,
		DestinationName:    info.config.DestinationName,
		FetchSourceVariant: true,
	})
	if err != nil {
		logger.Error("Failed to get flow metadata", slog.Any("error", err))
		return err
	}
	ctx = context.WithValue(ctx, internal.FlowMetadataKey, flowMetadata)
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.GetLogRetentionConnector](ctx, nil, a.CatalogPool, info.config.SourceName)
	if errors.Is(err, errors.ErrUnsupported) {
		return nil
	} else if err != nil {
		logger.Error("Failed to create connector to emit log retention", slog.Any("error", err))
		return err
	}
	defer srcClose(ctx)

	peerName := info.config.SourceName
	logRetentionHours, err := srcConn.GetLogRetentionHours(ctx)
	if err != nil {
		logger.Error("Failed to get log retention hours", slog.Any("error", err))
	}

	if logRetentionHours > 0 {
		logRetentionGauge.Record(ctx, logRetentionHours)
		logger.Info("Emitted log retention hours", slog.String("peerName", peerName), slog.Float64("logRetentionHours", logRetentionHours))
		return nil
	}

	logger.Warn("Log retention hours is not set or is zero, skipping emission",
		slog.String("peerName", peerName), slog.Float64("logRetentionHours", logRetentionHours))
	return nil
}

var activeFlowStatuses = map[protos.FlowStatus]struct{}{
	protos.FlowStatus_STATUS_RUNNING:   {},
	protos.FlowStatus_STATUS_PAUSED:    {},
	protos.FlowStatus_STATUS_PAUSING:   {},
	protos.FlowStatus_STATUS_DRAINING:  {},
	protos.FlowStatus_STATUS_SETUP:     {},
	protos.FlowStatus_STATUS_SNAPSHOT:  {},
	protos.FlowStatus_STATUS_RESYNC:    {},
	protos.FlowStatus_STATUS_MODIFYING: {},
}

func (a *FlowableActivity) QRepHasNewRows(ctx context.Context,
	config *protos.QRepConfig, last *protos.QRepPartition,
) (bool, error) {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "scanning for new rows"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), config.FlowJobName))

	// TODO implement for other QRepPullConnector sources
	srcConn, srcClose, err := connectors.GetByNameAs[*connpostgres.PostgresConnector](ctx, config.Env, a.CatalogPool, config.SourceName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return true, nil
		}
		return false, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get qrep source connector: %w", err))
	}
	defer srcClose(ctx)

	logger.Info(fmt.Sprintf("current last partition value is %v", last))

	maxValue, err := srcConn.GetMaxValue(ctx, config, last)
	if err != nil {
		return false, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to check for new rows: %w", err))
	}

	if maxValue == nil || last == nil || last.Range == nil {
		return maxValue != nil, nil
	}

	switch x := last.Range.Range.(type) {
	case *protos.PartitionRange_IntRange:
		if maxValue.(int64) > x.IntRange.End {
			return true, nil
		}
	case *protos.PartitionRange_UintRange:
		if maxValue.(uint64) > x.UintRange.End {
			return true, nil
		}
	case *protos.PartitionRange_TimestampRange:
		if maxValue.(time.Time).After(x.TimestampRange.End.AsTime()) {
			return true, nil
		}
	case *protos.PartitionRange_StringRange:
		// checking for new rows is only possible for standalone QRepFlowWorkflow;
		// this is a legacy feature and string partitioning is not supported
		return false, errors.New("checking for new rows by a string partition range is not supported")
	default:
		return false, fmt.Errorf("unknown range type: %v", x)
	}

	return false, nil
}

func (a *FlowableActivity) RenameTables(ctx context.Context, config *protos.RenameTablesInput) (*protos.RenameTablesOutput, error) {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "renaming tables for job"
	})
	defer shutdown()

	var renameOutput *protos.RenameTablesOutput
	ctx = context.WithValue(ctx, shared.FlowNameKey, config.FlowJobName)
	renameWithSoftDeleteConn, renameWithSoftDeleteClose, err := connectors.GetByNameAs[connectors.RenameTablesWithSoftDeleteConnector](
		ctx, nil, a.CatalogPool, config.PeerName)
	if err != nil {
		if err == errors.ErrUnsupported {
			// Rename without soft-delete
			renameConn, renameClose, renameErr := connectors.GetByNameAs[connectors.RenameTablesConnector](
				ctx, nil, a.CatalogPool, config.PeerName)
			if renameErr != nil {
				return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get rename connector: %w", renameErr))
			}
			defer renameClose(ctx)

			a.Alerter.LogFlowInfo(ctx, config.FlowJobName, "Renaming tables for resync")
			renameOutput, err = renameConn.RenameTables(ctx, config)
			if err != nil {
				return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to rename tables: %w", err))
			}

			err = a.updateTableSchemaMappingForResync(ctx, config.RenameTableOptions, config.FlowJobName)
			if err != nil {
				return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName,
					fmt.Errorf("failed to update table_schema_mapping after resync: %w", err))
			}

			a.Alerter.LogFlowInfo(ctx, config.FlowJobName, fmt.Sprintf("Resync completed for %d tables", len(config.RenameTableOptions)))
			return renameOutput, nil
		}
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to get rename with soft-delete connector: %w", err))
	}
	defer renameWithSoftDeleteClose(ctx)

	// Rename with soft-delete
	tableNameSchemaMapping := make(map[string]*protos.TableSchema, len(config.RenameTableOptions))
	for _, option := range config.RenameTableOptions {
		schema, err := internal.LoadTableSchemaFromCatalog(
			ctx,
			a.CatalogPool,
			config.FlowJobName,
			option.CurrentName,
		)
		if err != nil {
			return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to load schema to rename tables: %w", err))
		}
		tableNameSchemaMapping[option.CurrentName] = schema
	}
	a.Alerter.LogFlowInfo(ctx, config.FlowJobName, "Renaming tables for resync with soft-delete")
	renameOutput, err = renameWithSoftDeleteConn.RenameTables(ctx, config, tableNameSchemaMapping)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName, fmt.Errorf("failed to rename tables: %w", err))
	}

	err = a.updateTableSchemaMappingForResync(ctx, config.RenameTableOptions, config.FlowJobName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, config.FlowJobName,
			fmt.Errorf("failed to update table_schema_mapping after resync with soft-delete: %w", err))
	}

	a.Alerter.LogFlowInfo(ctx, config.FlowJobName,
		fmt.Sprintf("Resync with soft-delete completed for %d tables", len(config.RenameTableOptions)))
	return renameOutput, nil
}

func (a *FlowableActivity) updateTableSchemaMappingForResync(
	ctx context.Context,
	renameOptions []*protos.RenameTableOption,
	flowJobName string,
) error {
	tx, err := a.CatalogPool.Begin(ctx)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, flowJobName, fmt.Errorf("failed to begin updating table_schema_mapping: %w", err))
	}
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), flowJobName))
	defer shared.RollbackTx(tx, logger)

	for _, option := range renameOptions {
		if option.NewName != option.CurrentName {
			if _, err := tx.Exec(
				ctx,
				"delete from table_schema_mapping where flow_name = $1 and table_name = $2",
				flowJobName,
				option.NewName,
			); err != nil {
				return a.Alerter.LogFlowError(ctx, flowJobName, fmt.Errorf("failed to update table_schema_mapping: %w", err))
			}
		}
		if _, err := tx.Exec(
			ctx,
			"update table_schema_mapping set table_name = $3 where flow_name = $1 and table_name = $2",
			flowJobName,
			option.CurrentName,
			option.NewName,
		); err != nil {
			return a.Alerter.LogFlowError(ctx, flowJobName, fmt.Errorf("failed to update table_schema_mapping: %w", err))
		}
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return a.Alerter.LogFlowError(ctx, flowJobName, fmt.Errorf("failed to commit updating table_schema_mapping: %w", commitErr))
	}
	return nil
}

func (a *FlowableActivity) DeleteMirrorStats(ctx context.Context, flowName string) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "deleting mirror stats"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, flowName)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), flowName))
	if err := monitoring.DeleteMirrorStats(ctx, logger, a.CatalogPool, flowName); err != nil {
		logger.Warn("was not able to delete mirror stats", slog.Any("error", err))
		return err
	}

	return nil
}

func (a *FlowableActivity) CreateTablesFromExisting(ctx context.Context, req *protos.CreateTablesFromExistingInput) (
	*protos.CreateTablesFromExistingOutput, error,
) {
	ctx = context.WithValue(ctx, shared.FlowNameKey, req.FlowJobName)
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.CreateTablesFromExistingConnector](ctx, nil, a.CatalogPool, req.PeerName)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, req.FlowJobName, fmt.Errorf("failed to get connector: %w", err))
	}
	defer dstClose(ctx)

	return dstConn.CreateTablesFromExisting(ctx, req)
}

func (a *FlowableActivity) ReplicateXminPartition(ctx context.Context,
	config *protos.QRepConfig,
	partition *protos.QRepPartition,
	runUUID string,
) (int64, error) {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "syncing xmin"
	})
	defer shutdown()

	// xmin mirrors are standalone QRep mirrors, which don't set it
	config.SourceType = protos.DBType_POSTGRES

	switch config.System {
	case protos.TypeSystem_Q:
		stream := model.NewQRecordStream(shared.QRepChannelSize)
		return replicateXminPartition(ctx, a, config, partition, runUUID,
			stream, stream,
			(*connpostgres.PostgresConnector).PullXminRecordStream,
			connectors.QRepSyncConnector.SyncQRepRecords)
	case protos.TypeSystem_PG:
		pgread, pgwrite := connpostgres.NewPgCopyPipe()
		return replicateXminPartition(ctx, a, config, partition, runUUID,
			pgwrite, pgread,
			(*connpostgres.PostgresConnector).PullXminPgRecordStream,
			connectors.QRepSyncPgConnector.SyncPgQRepRecords)
	default:
		return 0, fmt.Errorf("unknown type system %d", config.System)
	}
}

// AddTablesToPublication sets up replication of tables added to a running mirror on
// any source that needs it. It keeps its original name because
// that is the activity type recorded in the history of running workflows.
func (a *FlowableActivity) AddTablesToPublication(ctx context.Context, cfg *protos.FlowConnectionConfigsCore,
	additionalTableMappings []*protos.TableMapping,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "adding tables to replication"
	})
	defer shutdown()

	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)
	srcConn, srcClose, err := connectors.GetByNameAs[connectors.TableAdditionSourceConnector](
		ctx, cfg.Env, a.CatalogPool, cfg.SourceName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil
		}
		return fmt.Errorf("failed to get source connector: %w", err)
	}
	defer srcClose(ctx)

	if err := srcConn.AddTablesToReplication(ctx, &protos.AddTablesToReplicationInput{
		FlowJobName:      cfg.FlowJobName,
		PublicationName:  cfg.PublicationName,
		AdditionalTables: additionalTableMappings,
	}); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}

	a.Alerter.LogFlowInfo(ctx, cfg.FlowJobName, fmt.Sprintf("set up replication for %d additional tables",
		len(additionalTableMappings)))
	return nil
}

func (a *FlowableActivity) RemoveTablesFromPublication(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	removedTablesMapping []*protos.TableMapping,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "removing tables from publication"
	})
	defer shutdown()
	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)
	srcConn, srcClose, err := connectors.GetByNameAs[*connpostgres.PostgresConnector](ctx, cfg.Env, a.CatalogPool, cfg.SourceName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil
		}
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to get source connector: %w", err))
	}
	defer srcClose(ctx)

	if err := srcConn.RemoveTablesFromPublication(ctx, &protos.RemoveTablesFromPublicationInput{
		FlowJobName:     cfg.FlowJobName,
		PublicationName: cfg.PublicationName,
		TablesToRemove:  removedTablesMapping,
	}); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}

	a.Alerter.LogFlowInfo(ctx, cfg.FlowJobName, fmt.Sprintf("removed %d tables from publication %s",
		len(removedTablesMapping), cfg.PublicationName))
	return nil
}

func (a *FlowableActivity) RemoveTablesFromRawTable(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	tablesToRemove []*protos.TableMapping,
) error {
	shutdown := common.HeartbeatRoutine(ctx, func() string {
		return "removing tables from raw table"
	})
	defer shutdown()
	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)

	destinationType, err := connectors.LoadPeerType(ctx, a.CatalogPool, cfg.DestinationName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to load destination peer type: %w", err))
	}
	if isQueryCDCPath(cfg, destinationType) {
		// No raw table in the query-based CDC path.
		return nil
	}
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), cfg.FlowJobName))
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, a.CatalogPool)
	normBatchID, err := pgMetadata.GetLastNormalizeBatchID(ctx, cfg.FlowJobName)
	if err != nil {
		logger.Error("[RemoveTablesFromRawTable] failed to get last normalize batch id", slog.Any("error", err))
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}

	syncBatchID, err := pgMetadata.GetLastSyncBatchID(ctx, cfg.FlowJobName)
	if err != nil {
		logger.Error("[RemoveTablesFromRawTable] failed to get last sync batch id", slog.Any("error", err))
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}

	tableNames := make([]string, 0, len(tablesToRemove))
	for _, table := range tablesToRemove {
		tableNames = append(tableNames, table.DestinationTableIdentifier)
	}
	slices.Sort(tableNames)
	tableNames = slices.Compact(tableNames)
	if len(tableNames) == 0 || syncBatchID <= normBatchID {
		logger.Info("[RemoveTablesFromRawTable] no pending raw rows to remove, skipping",
			slog.Int64("syncBatchID", syncBatchID), slog.Int64("normalizeBatchID", normBatchID),
			slog.Int("tables", len(tableNames)))
		return nil
	}

	dstConn, dstClose, err := connectors.GetByNameAs[connectors.RawTableConnector](ctx, cfg.Env, a.CatalogPool, cfg.DestinationName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			// For connectors where raw table is not a concept,
			// we can ignore the error
			return nil
		}
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName,
			fmt.Errorf("[RemoveTablesFromRawTable] failed to get destination connector: %w", err),
		)
	}
	defer dstClose(ctx)

	if err := dstConn.RemoveTableEntriesFromRawTable(ctx, &protos.RemoveTablesFromRawTableInput{
		FlowJobName:           cfg.FlowJobName,
		DestinationTableNames: tableNames,
		SyncBatchId:           syncBatchID,
		NormalizeBatchId:      normBatchID,
	}); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}
	return nil
}

// SkipPendingNormalizeForTables moves the per-table normalize watermark of the given tables to the last
// sync batch, so normalize skips them for every batch synced so far.
func (a *FlowableActivity) SkipPendingNormalizeForTables(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	tableMappings []*protos.TableMapping,
) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), cfg.FlowJobName))
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(logger, a.CatalogPool)
	syncBatchID, err := pgMetadata.GetLastSyncBatchID(ctx, cfg.FlowJobName)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to get last sync batch id: %w", err))
	}

	for _, tm := range tableMappings {
		if err := pgMetadata.SetLastNormalizedBatchIDForTable(
			ctx, cfg.FlowJobName, tm.DestinationTableIdentifier, syncBatchID,
		); err != nil {
			return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
		}
	}
	return nil
}

// CleanupCancelledTableResync removes catalog leftovers of a cancelled table resync: snapshot stats of
// "_resync" tables and their table_schema_mapping rows. The "_resync" destination tables are
// left in place, the next resync of those tables replaces them.
func (a *FlowableActivity) CleanupCancelledTableResync(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	tableMappings []*protos.TableMapping,
) error {
	ctx = context.WithValue(ctx, shared.FlowNameKey, cfg.FlowJobName)
	resyncTableNames := make([]string, 0, len(tableMappings))
	for _, tm := range tableMappings {
		// skip tables resynced in place, their rows belong to the live table
		if resyncTable := internal.CDCResyncDestinationTable(tm); resyncTable != tm.DestinationTableIdentifier {
			resyncTableNames = append(resyncTableNames, resyncTable)
		}
	}

	tx, err := a.CatalogPool.Begin(ctx)
	if err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to begin cleanup of cancelled resync: %w", err))
	}
	defer shared.RollbackTx(tx, internal.LoggerFromCtx(ctx))

	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.qrep_partitions qp
		WHERE EXISTS (
			SELECT 1 FROM peerdb_stats.qrep_runs qr
			WHERE qr.flow_name = qp.flow_name AND qr.run_uuid = qp.run_uuid
			AND qr.parent_mirror_name = $1 AND qr.destination_table = ANY($2)
		)`, cfg.FlowJobName, resyncTableNames); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to cleanup qrep_partitions: %w", err))
	}
	if _, err := tx.Exec(ctx, `DELETE FROM peerdb_stats.qrep_runs
		WHERE parent_mirror_name = $1 AND destination_table = ANY($2)`,
		cfg.FlowJobName, resyncTableNames); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to cleanup qrep_runs: %w", err))
	}
	if _, err := tx.Exec(ctx, "DELETE FROM table_schema_mapping WHERE flow_name = $1 AND table_name = ANY($2)",
		cfg.FlowJobName, resyncTableNames); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to cleanup table_schema_mapping: %w", err))
	}
	if err := tx.Commit(ctx); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, fmt.Errorf("failed to commit cleanup of cancelled resync: %w", err))
	}
	return nil
}

func (a *FlowableActivity) RemoveTablesFromCatalog(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	tablesToRemove []*protos.TableMapping,
) error {
	removedTables := make([]string, 0, len(tablesToRemove))
	for _, tm := range tablesToRemove {
		removedTables = append(removedTables, tm.DestinationTableIdentifier)
	}

	if _, err := a.CatalogPool.Exec(
		ctx,
		"delete from table_schema_mapping where flow_name = $1 and table_name = ANY($2)",
		cfg.FlowJobName,
		removedTables,
	); err != nil {
		return a.Alerter.LogFlowError(ctx, cfg.FlowJobName, err)
	}

	return nil
}

func (a *FlowableActivity) RemoveFlowDetailsFromCatalog(
	ctx context.Context,
	req *model.RemoveFlowDetailsFromCatalogRequest,
) error {
	flowName := req.FlowName
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), req.FlowName))
	tx, err := a.CatalogPool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction to remove flow details from catalog: %w", err)
	}
	defer shared.RollbackTx(tx, logger)

	if _, err := tx.Exec(ctx, "DELETE FROM table_schema_mapping WHERE flow_name=$1", flowName); err != nil {
		return fmt.Errorf("unable to clear table_schema_mapping in catalog: %w", err)
	}

	if !req.Resync {
		ct, err := tx.Exec(ctx, "DELETE FROM flows WHERE name=$1", flowName)
		if err != nil {
			return fmt.Errorf("unable to remove flow entry in catalog: %w", err)
		}
		if ct.RowsAffected() == 0 {
			logger.Warn("flow entry not found in catalog, 0 records deleted")
		} else {
			logger.Info("flow entries removed from catalog",
				slog.Int64("rowsAffected", ct.RowsAffected()))
		}
	}

	if err := connmetadata.SyncFlowCleanupInTx(ctx, tx, flowName); err != nil {
		return fmt.Errorf("unable to clear metadata for flow cleanup: %w", err)
	}

	// only for ClickHouse, should be a no-op for other destination connectors
	if _, err := tx.Exec(ctx, `DELETE FROM ch_s3_stage WHERE flow_job_name = $1`, flowName); err != nil {
		return fmt.Errorf("failed to clear avro stage for flow %s: %w", flowName, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction to remove flow details from catalog: %w", err)
	}

	return nil
}

func getPeerHostName(peerType protos.DBType, peer *protos.Peer) string {
	switch peerType {
	case protos.DBType_POSTGRES:
		return shared.Val(peer.GetPostgresConfig()).Host
	case protos.DBType_MYSQL:
		return shared.Val(peer.GetMysqlConfig()).Host
	case protos.DBType_MONGO:
		return shared.Val(peer.GetMongoConfig()).TlsHost
	case protos.DBType_CLICKHOUSE:
		return shared.Val(peer.GetClickhouseConfig()).Host
	}
	return ""
}

// NOTE: this activity is used on the path between CDCFlowWorkflow start and the signal handler for running state.
// If it's unable to progress for whatever reason, the upgrades will break and very unpleasant manual recovery will be needed.
// If you have to modify it, do it carefully and think through the edge cases.
func (a *FlowableActivity) GetFlowMetadata(
	ctx context.Context,
	input *protos.FlowContextMetadataInput,
) (*protos.FlowContextMetadata, error) {
	logger := log.With(internal.LoggerFromCtx(ctx), slog.String(string(shared.FlowNameKey), input.FlowName))
	peerNames := make([]string, 0, 2)
	if input.SourceName != "" {
		peerNames = append(peerNames, input.SourceName)
	}
	if input.DestinationName != "" {
		peerNames = append(peerNames, input.DestinationName)
	}
	peers, err := connectors.LoadPeers(ctx, a.CatalogPool, peerNames)
	if err != nil {
		return nil, a.Alerter.LogFlowError(ctx, input.FlowName, err)
	}
	var sourcePeer, destinationPeer *protos.PeerContextMetadata
	if input.SourceName != "" {
		sourcePeer = &protos.PeerContextMetadata{
			Name:     input.SourceName,
			Type:     peers[input.SourceName].Type,
			Hostname: getPeerHostName(peers[input.SourceName].Type, peers[input.SourceName]),
		}
	}
	if input.DestinationName != "" {
		destinationPeer = &protos.PeerContextMetadata{
			Name:     input.DestinationName,
			Type:     peers[input.DestinationName].Type,
			Hostname: getPeerHostName(peers[input.DestinationName].Type, peers[input.DestinationName]),
		}
	}

	// Detect source database variant
	if input.FetchSourceVariant && input.SourceName != "" {
		// Use a short timeout for optional variant detection to avoid consuming entire activity timeout
		variantCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if srcConn, srcClose, err := connectors.GetByNameAs[connectors.DatabaseVariantConnector](
			variantCtx, nil, a.CatalogPool, input.SourceName,
		); err == nil {
			if variant, variantErr := srcConn.GetDatabaseVariant(variantCtx); variantErr == nil {
				sourcePeer.Variant = variant
			} else {
				logger.Warn("failed to get source database variant", slog.Any("error", variantErr))
			}
			srcClose(ctx)
		} else if !errors.Is(err, errors.ErrUnsupported) {
			logger.Warn("failed to get source connector to detect database variant", slog.Any("error", err))
		}
	}

	tags, err := alerting.GetTags(ctx, a.CatalogPool, input.FlowName)
	if err != nil {
		logger.Warn("failed to get tags for flow", slog.Any("error", err))
	}

	logger.Debug("loaded peer types for flow", slog.String("flowName", input.FlowName),
		slog.String("sourceName", input.SourceName), slog.String("destinationName", input.DestinationName),
		slog.Int("peerTypes", len(peers)))
	return &protos.FlowContextMetadata{
		FlowName:    input.FlowName,
		Source:      sourcePeer,
		Destination: destinationPeer,
		Status:      input.Status,
		IsResync:    input.IsResync,
		Tags:        tags,
	}, nil
}

func (a *FlowableActivity) UpdateCDCConfigInCatalogActivity(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) error {
	return internal.UpdateCDCConfigInCatalog(ctx, a.CatalogPool, internal.LoggerFromCtx(ctx), cfg)
}

func (a *FlowableActivity) PeerDBFullRefreshOverwriteMode(ctx context.Context, env map[string]string) (bool, error) {
	return internal.PeerDBFullRefreshOverwriteMode(ctx, env)
}

func (a *FlowableActivity) PeerDBClickHouseInitialLoadAllowNonEmptyTables(
	ctx context.Context, env map[string]string,
) (bool, error) {
	return internal.PeerDBClickHouseInitialLoadAllowNonEmptyTables(ctx, env)
}

func (a *FlowableActivity) ReportStatusMetric(ctx context.Context, status protos.FlowStatus) error {
	_, isActive := activeFlowStatuses[status]
	a.OtelManager.Metrics.FlowStatusGauge.Record(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String(otel_metrics.FlowStatusKey, status.String()),
		attribute.Bool(otel_metrics.IsFlowActiveKey, isActive),
	)))
	return nil
}

func (a *FlowableActivity) PeerDBPGAutomatedSchemaDump(ctx context.Context, env map[string]string) (bool, error) {
	return internal.PeerDBPGAutomatedSchemaDump(ctx, env)
}

func (a *FlowableActivity) RunPgDumpSchema(
	ctx context.Context,
	input *protos.RunPgDumpSchemaInput,
) (bool, error) {
	logger := internal.LoggerFromCtx(ctx)
	ctx = context.WithValue(ctx, shared.FlowNameKey, input.FlowName)

	srcPeer, err := connectors.LoadPeer(ctx, a.CatalogPool, input.SourceName)
	if err != nil {
		return false, a.Alerter.LogFlowError(ctx, input.FlowName, fmt.Errorf("failed to load source peer: %w", err))
	}

	dstPeer, err := connectors.LoadPeer(ctx, a.CatalogPool, input.DestinationName)
	if err != nil {
		return false, a.Alerter.LogFlowError(ctx, input.FlowName, fmt.Errorf("failed to load destination peer: %w", err))
	}

	srcPgConfig, ok := srcPeer.Config.(*protos.Peer_PostgresConfig)
	if !ok {
		return false, a.Alerter.LogFlowError(ctx, input.FlowName, fmt.Errorf("source peer %s is not a PostgreSQL peer", input.SourceName))
	}

	dstPgConfig, ok := dstPeer.Config.(*protos.Peer_PostgresConfig)
	if !ok {
		return false, a.Alerter.LogFlowError(ctx, input.FlowName,
			fmt.Errorf("destination peer %s is not a PostgreSQL peer", input.DestinationName))
	}

	// skip schema migration for peers using SSH tunnels
	if srcPgConfig.PostgresConfig.SshConfig != nil {
		logger.Info("skipping pg_dump schema migration: source peer uses SSH tunnel")
		return false, nil
	}
	if dstPgConfig.PostgresConfig.SshConfig != nil {
		logger.Info("skipping pg_dump schema migration: destination peer uses SSH tunnel")
		return false, nil
	}

	// skip schema migration for non-password auth (e.g. IAM)
	if srcPgConfig.PostgresConfig.AuthType != protos.PostgresAuthType_POSTGRES_PASSWORD {
		logger.Info("skipping pg_dump schema migration: source peer uses non-password auth")
		return false, nil
	}
	if dstPgConfig.PostgresConfig.AuthType != protos.PostgresAuthType_POSTGRES_PASSWORD {
		logger.Info("skipping pg_dump schema migration: destination peer uses non-password auth")
		return false, nil
	}

	logger.Info("running pg_dump schema migration from source to destination",
		slog.String("source", input.SourceName), slog.String("destination", input.DestinationName))
	a.Alerter.LogFlowInfo(ctx, input.FlowName,
		fmt.Sprintf("starting pg_dump schema migration from %s to %s", input.SourceName, input.DestinationName))

	start := time.Now()
	ignoredErrors, err := connpostgres.RunPgDumpSchema(ctx, srcPgConfig.PostgresConfig, dstPgConfig.PostgresConfig)
	if err != nil {
		return false, a.Alerter.LogFlowError(ctx, input.FlowName, fmt.Errorf("pg_dump schema migration failed: %w", err))
	}

	elapsed := time.Since(start).Round(time.Millisecond)
	if ignoredErrors != "" {
		logger.Warn("pg_dump schema migration completed with skipped statements",
			slog.Duration("elapsed", elapsed), slog.String("errors", ignoredErrors))
		a.Alerter.LogFlowWarning(ctx, input.FlowName,
			fmt.Errorf("pg_dump schema migration completed in %s, but some statements were skipped:\n%s", elapsed, ignoredErrors))
		return true, nil
	}

	logger.Info("pg_dump schema migration completed successfully", slog.Duration("elapsed", elapsed))
	a.Alerter.LogFlowInfo(ctx, input.FlowName,
		fmt.Sprintf("pg_dump schema migration completed successfully in %s", elapsed))
	return true, nil
}
