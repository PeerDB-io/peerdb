package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tEnums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/PeerDB-io/peerdb/flow/alerting"
	"github.com/PeerDB-io/peerdb/flow/connectors"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils/structured"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pconv "github.com/PeerDB-io/peerdb/flow/proto_conversions"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/concurrency"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/telemetry"
	peerflow "github.com/PeerDB-io/peerdb/flow/workflows"
)

// grpc server implementation
type FlowRequestHandler struct {
	temporalClient      client.Client
	pool                shared.CatalogPool
	alerter             *alerting.Alerter
	peerflowTaskQueueID string
}

func NewFlowRequestHandler(ctx context.Context, temporalClient client.Client, pool shared.CatalogPool, taskQueue string) *FlowRequestHandler {
	return &FlowRequestHandler{
		temporalClient:      temporalClient,
		pool:                pool,
		peerflowTaskQueueID: taskQueue,
		alerter:             alerting.NewAlerter(ctx, pool, nil),
	}
}

func (h *FlowRequestHandler) getPeerID(ctx context.Context, peerName string) (int32, error) {
	var id pgtype.Int4
	var peerType pgtype.Int4
	err := h.pool.QueryRow(ctx, "SELECT id,type FROM peers WHERE name = $1", peerName).Scan(&id, &peerType)
	if err != nil {
		slog.ErrorContext(ctx, "unable to query peer id for peer "+peerName, slog.Any("error", err))
		return -1, fmt.Errorf("unable to query peer id for peer %s: %s", peerName, err)
	}
	return id.Int32, nil
}

func (h *FlowRequestHandler) determineFlags(
	ctx context.Context,
	env map[string]string,
	destPeerName string,
) ([]string, error) {
	conn, connClose, err := connectors.GetByNameAs[connectors.GetFlagsConnector](ctx, env, h.pool, destPeerName)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get destination connector: %w", err)
	}
	defer connClose(ctx)

	return conn.GetFlags(ctx)
}

func (h *FlowRequestHandler) cdcJobEntryExists(ctx context.Context, flowJobName string) (bool, error) {
	var exists bool
	err := h.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM flows WHERE name = $1)`, flowJobName).Scan(&exists)
	return exists, err
}

func (h *FlowRequestHandler) createCdcJobEntry(ctx context.Context,
	connectionConfigs *protos.FlowConnectionConfigsCore, workflowID string, idempotent bool,
) error {
	sourcePeerID, srcErr := h.getPeerID(ctx, connectionConfigs.SourceName)
	if srcErr != nil {
		return fmt.Errorf("unable to get peer id for source peer %s: %w",
			connectionConfigs.SourceName, srcErr)
	}

	destinationPeerID, dstErr := h.getPeerID(ctx, connectionConfigs.DestinationName)
	if dstErr != nil {
		return fmt.Errorf("unable to get peer id for target peer %s: %w",
			connectionConfigs.DestinationName, dstErr)
	}

	cfgBytes, err := proto.Marshal(connectionConfigs)
	if err != nil {
		return fmt.Errorf("unable to marshal flow config: %w", err)
	}

	if _, err = h.pool.Exec(ctx,
		`INSERT INTO flows (workflow_id, name, source_peer, destination_peer, config_proto, status,	description)
		VALUES ($1,$2,$3,$4,$5,$6,'gRPC')`,
		workflowID, connectionConfigs.FlowJobName, sourcePeerID, destinationPeerID, cfgBytes, protos.FlowStatus_STATUS_SETUP,
	); err != nil && !(idempotent && shared.IsSQLStateError(err, pgerrcode.UniqueViolation)) {
		return fmt.Errorf("unable to insert into flows table for flow %s: %w",
			connectionConfigs.FlowJobName, err)
	}

	return nil
}

func (h *FlowRequestHandler) createQRepJobEntry(ctx context.Context,
	req *protos.CreateQRepFlowRequest, workflowID string,
) error {
	sourcePeerName := req.QrepConfig.SourceName
	sourcePeerID, srcErr := h.getPeerID(ctx, sourcePeerName)
	if srcErr != nil {
		return fmt.Errorf("unable to get peer id for source peer %s: %w",
			sourcePeerName, srcErr)
	}

	destinationPeerName := req.QrepConfig.DestinationName
	destinationPeerID, dstErr := h.getPeerID(ctx, destinationPeerName)
	if dstErr != nil {
		return fmt.Errorf("unable to get peer id for target peer %s: %w",
			destinationPeerName, dstErr)
	}

	cfgBytes, err := proto.Marshal(req.QrepConfig)
	if err != nil {
		return fmt.Errorf("unable to marshal qrep config: %w", err)
	}

	flowName := req.QrepConfig.FlowJobName
	if _, err := h.pool.Exec(ctx, `INSERT INTO flows(workflow_id,name,source_peer,destination_peer,config_proto,status,
		description, query_string) VALUES ($1,$2,$3,$4,$5,$6,'gRPC',$7)
	`, workflowID, flowName, sourcePeerID, destinationPeerID, cfgBytes, protos.FlowStatus_STATUS_RUNNING,
		req.QrepConfig.Query,
	); err != nil {
		return fmt.Errorf("unable to insert into flows table for flow %s with source table %s: %w",
			flowName, req.QrepConfig.WatermarkTable, err)
	}

	return nil
}

func getWorkflowID(flowName string) string {
	return flowName + "-peerflow"
}

func (h *FlowRequestHandler) CreateCDCFlow(
	ctx context.Context, req *protos.CreateCDCFlowRequest,
) (*protos.CreateCDCFlowResponse, APIError) {
	cfg := req.ConnectionConfigs
	if cfg == nil {
		return nil, NewInvalidArgumentApiError(fmt.Errorf("connection configs cannot be nil"))
	}
	if err := internal.ValidateEnv(cfg.Env); err != nil {
		return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid settings override: %w", err))
	}
	if internalVersion, err := internal.PeerDBForceInternalVersion(ctx, cfg.Env); err != nil {
		return nil, NewInternalApiError(err)
	} else {
		cfg.Version = internalVersion
	}
	if flags, err := h.determineFlags(ctx, cfg.Env, cfg.DestinationName); err != nil {
		return nil, NewInternalApiError(err)
	} else {
		cfg.Flags = flags
	}

	if !req.AttachToExisting {
		if exists, err := h.cdcJobEntryExists(ctx, cfg.FlowJobName); err != nil {
			return nil, NewInternalApiError(fmt.Errorf("unable to check flow job entry: %w", err))
		} else if exists {
			return nil, NewAlreadyExistsApiError(fmt.Errorf("flow already exists: %s", cfg.FlowJobName))
		}
	}

	workflowID := getWorkflowID(cfg.FlowJobName)
	desc, err := h.temporalClient.DescribeWorkflow(ctx, workflowID, "")
	if _, ok := errors.AsType[*serviceerror.NotFound](err); err != nil && !ok {
		return nil, NewInternalApiError(fmt.Errorf("failed to query the workflow execution: %w", err))
	} else if err == nil {
		// If workflow is actively running, handle based on AttachToExisting
		// Workflows in terminal states are fine
		if desc.WorkflowExecutionMetadata.Status == tEnums.WORKFLOW_EXECUTION_STATUS_RUNNING ||
			desc.WorkflowExecutionMetadata.Status == tEnums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW {
			if req.AttachToExisting {
				// Idempotent attach to running workflow
				return &protos.CreateCDCFlowResponse{
					WorkflowId: workflowID,
				}, nil
			} else {
				// Can't create duplicate of running workflow
				return nil, NewAlreadyExistsApiError(fmt.Errorf("workflow already exists for flow: %s", cfg.FlowJobName))
			}
		}
	}
	// No running workflow, do the validations and start a new one

	for _, tm := range cfg.TableMappings {
		structured.NormalizeStructuredIngestionTypes(tm.StructuredIngestionConfig, tm.Columns)
	}

	// Use idempotent validation that skips mirror existence check
	connectionConfigsCore := pconv.FlowConnectionConfigsToCore(req.ConnectionConfigs)
	if connectionConfigsCore.SkipValidation == nil || !*connectionConfigsCore.SkipValidation {
		if _, err := h.validateCDCMirrorImpl(ctx, connectionConfigsCore, true, !connectionConfigsCore.Resync); err != nil {
			slog.ErrorContext(ctx, "validate mirror error", slog.Any("error", err))
			return nil, NewInternalApiError(fmt.Errorf("invalid mirror: %w", err))
		}
	}

	if resp, err := h.createCDCFlow(ctx, connectionConfigsCore, workflowID); err != nil {
		return nil, NewInternalApiError(err)
	} else {
		telemetry.LogActivityCreateFlow(ctx, connectionConfigsCore.FlowJobName)
		return resp, nil
	}
}

func (h *FlowRequestHandler) createCDCFlow(
	ctx context.Context, connectionConfigs *protos.FlowConnectionConfigsCore, workflowID string,
) (*protos.CreateCDCFlowResponse, error) {
	workflowOptions := client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                h.peerflowTaskQueueID,
		TypedSearchAttributes:    shared.NewSearchAttributes(connectionConfigs.FlowJobName),
		WorkflowIDConflictPolicy: tEnums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, // two racing requests end up with the same workflow
		WorkflowIDReusePolicy:    tEnums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, // but creating the same id as a completed one is allowed
	}

	if err := h.createCdcJobEntry(ctx, connectionConfigs, workflowID, true); err != nil {
		slog.ErrorContext(ctx, "unable to create flow job entry", slog.Any("error", err))
		return nil, fmt.Errorf("unable to create flow job entry: %w", err)
	}

	if _, err := h.temporalClient.ExecuteWorkflow(ctx, workflowOptions, peerflow.CDCFlowWorkflow, connectionConfigs, nil); err != nil {
		slog.ErrorContext(ctx, "unable to start PeerFlow workflow", slog.Any("error", err))
		return nil, fmt.Errorf("unable to start PeerFlow workflow: %w", err)
	}

	return &protos.CreateCDCFlowResponse{
		WorkflowId: workflowID,
	}, nil
}

func (h *FlowRequestHandler) CreateQRepFlow(
	ctx context.Context, req *protos.CreateQRepFlowRequest,
) (*protos.CreateQRepFlowResponse, APIError) {
	cfg := req.QrepConfig
	if internalVersion, err := internal.PeerDBForceInternalVersion(ctx, cfg.Env); err != nil {
		return nil, NewInternalApiError(err)
	} else {
		cfg.Version = internalVersion
	}
	if flags, err := h.determineFlags(ctx, cfg.Env, cfg.DestinationName); err != nil {
		return nil, NewInternalApiError(err)
	} else {
		cfg.Flags = flags
	}

	structured.NormalizeStructuredIngestionTypes(cfg.StructuredIngestionConfig, cfg.Columns)
	if apiErr := h.checkQRepTableConfig(ctx, cfg); apiErr != nil {
		return nil, apiErr
	}

	workflowID := fmt.Sprintf("%s-qrepflow-%s", cfg.FlowJobName, uuid.New())
	workflowOptions := client.StartWorkflowOptions{
		ID:                    workflowID,
		TaskQueue:             h.peerflowTaskQueueID,
		TypedSearchAttributes: shared.NewSearchAttributes(cfg.FlowJobName),
	}
	if err := h.createQRepJobEntry(ctx, req, workflowID); err != nil {
		slog.ErrorContext(ctx, "unable to create flow job entry",
			slog.Any("error", err), slog.String("flowName", cfg.FlowJobName))
		return nil, NewInternalApiError(fmt.Errorf("unable to create flow job entry: %w", err))
	}
	dbtype, err := connectors.LoadPeerType(ctx, h.pool, cfg.SourceName)
	if err != nil {
		return nil, NewInternalApiError(err)
	}
	var workflowFn any
	if dbtype == protos.DBType_POSTGRES && cfg.WatermarkColumn == "xmin" {
		workflowFn = peerflow.XminFlowWorkflow
	} else {
		workflowFn = peerflow.QRepFlowWorkflow
	}

	cfg.ParentMirrorName = cfg.FlowJobName

	if _, err := h.temporalClient.ExecuteWorkflow(ctx, workflowOptions, workflowFn, cfg, nil); err != nil {
		slog.ErrorContext(ctx, "unable to start QRepFlow workflow",
			slog.Any("error", err), slog.String("flowName", cfg.FlowJobName))
		return nil, NewInternalApiError(fmt.Errorf("unable to start QRepFlow workflow: %w", err))
	}

	telemetry.LogActivityCreateFlow(ctx, cfg.FlowJobName)

	return &protos.CreateQRepFlowResponse{
		WorkflowId: workflowID,
	}, nil
}

func (h *FlowRequestHandler) dropFlow(
	ctx context.Context,
	flowJobName string,
	deleteStats bool,
) error {
	logs := slog.Group("shutdown-log", slog.String(string(shared.FlowNameKey), flowJobName))

	isCdc, err := h.isCDCFlow(ctx, flowJobName)
	if err != nil {
		slog.ErrorContext(ctx, "unable to check if workflow is cdc", logs, slog.Any("error", err))
		return fmt.Errorf("unable to determine if workflow is cdc: %w", err)
	}
	var cdcConfig *protos.FlowConnectionConfigs
	if isCdc {
		cdcConfig, err = h.getFlowConfigFromCatalog(ctx, flowJobName)
		if err != nil {
			slog.ErrorContext(ctx, "unable to get cdc config from catalog", logs, slog.Any("error", err))
			return fmt.Errorf("unable to get cdc config from catalog: %w", err)
		}
	}

	dropFlowWorkflowID := fmt.Sprintf("%s-dropflow-%s", flowJobName, uuid.New())
	workflowOptions := client.StartWorkflowOptions{
		ID:                    dropFlowWorkflowID,
		TaskQueue:             h.peerflowTaskQueueID,
		TypedSearchAttributes: shared.NewSearchAttributes(flowJobName),
	}

	if dropFlowHandle, err := h.temporalClient.ExecuteWorkflow(ctx, workflowOptions, peerflow.DropFlowWorkflow, &protos.DropFlowInput{
		FlowJobName:           flowJobName,
		DropFlowStats:         deleteStats,
		FlowConnectionConfigs: pconv.FlowConnectionConfigsToCore(cdcConfig),
		SkipDestinationDrop:   true,
		SkipSourceDrop:        true,
	}); err != nil {
		slog.ErrorContext(ctx, "unable to start DropFlow workflow", logs, slog.Any("error", err))
		return fmt.Errorf("unable to start DropFlow workflow: %w", err)
	} else if err := dropFlowHandle.Get(ctx, nil); err != nil {
		slog.ErrorContext(ctx, "DropFlow workflow did not execute successfully", logs, slog.Any("error", err))
		return fmt.Errorf("DropFlow workflow did not execute successfully: %w", err)
	}

	return nil
}

func (h *FlowRequestHandler) shutdownFlow(
	ctx context.Context,
	flowJobName string,
	deleteStats bool,
	skipDestinationDrop bool,
) error {
	workflowID, err := h.getWorkflowID(ctx, flowJobName)
	if err != nil {
		return err
	}

	logs := slog.Group("shutdown-log",
		slog.String(string(shared.FlowNameKey), flowJobName),
		slog.String("workflowId", workflowID),
	)

	if err := h.handleCancelWorkflow(ctx, workflowID, ""); err != nil {
		slog.ErrorContext(ctx, "unable to cancel workflow", logs, slog.Any("error", err))
		return fmt.Errorf("unable to wait for PeerFlow workflow to close: %w", err)
	}

	isCdc, err := h.isCDCFlow(ctx, flowJobName)
	if err != nil {
		slog.ErrorContext(ctx, "unable to check if workflow is cdc", logs, slog.Any("error", err))
		return fmt.Errorf("unable to determine if workflow is cdc: %w", err)
	}
	var cdcConfig *protos.FlowConnectionConfigs
	if isCdc {
		cdcConfig, err = h.getFlowConfigFromCatalog(ctx, flowJobName)
		if err != nil {
			slog.ErrorContext(ctx, "unable to get cdc config from catalog", logs, slog.Any("error", err))
			return fmt.Errorf("unable to get cdc config from catalog: %w", err)
		}
	}
	dropFlowWorkflowID := fmt.Sprintf("%s-dropflow-%s", flowJobName, uuid.New())
	workflowOptions := client.StartWorkflowOptions{
		ID:                    dropFlowWorkflowID,
		TaskQueue:             h.peerflowTaskQueueID,
		TypedSearchAttributes: shared.NewSearchAttributes(flowJobName),
	}

	dropFlowHandle, err := h.temporalClient.ExecuteWorkflow(ctx, workflowOptions, peerflow.DropFlowWorkflow, &protos.DropFlowInput{
		FlowJobName:           flowJobName,
		DropFlowStats:         deleteStats,
		FlowConnectionConfigs: pconv.FlowConnectionConfigsToCore(cdcConfig),
		SkipDestinationDrop:   skipDestinationDrop,
		// NOTE: Resync is false here during snapshot-only resync
	})
	if err != nil {
		slog.ErrorContext(ctx, "unable to start DropFlow workflow", logs, slog.Any("error", err))
		return fmt.Errorf("unable to start DropFlow workflow: %w", err)
	}

	cancelCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	errLatch := concurrency.NewLatch[error]()
	go func() {
		errLatch.Set(dropFlowHandle.Get(cancelCtx, nil))
	}()

	select {
	case <-errLatch.Chan():
		if err := errLatch.Wait(); err != nil {
			slog.ErrorContext(ctx, "DropFlow workflow did not execute successfully", logs, slog.Any("error", err))
			return fmt.Errorf("DropFlow workflow did not execute successfully: %w", err)
		}
	case <-time.After(5 * time.Minute):
		if err := h.handleCancelWorkflow(ctx, workflowID, ""); err != nil {
			slog.ErrorContext(ctx, "unable to wait for DropFlow workflow to close", logs, slog.Any("error", err))
			return fmt.Errorf("unable to wait for DropFlow workflow to close: %w", err)
		}
	}

	return nil
}

func (h *FlowRequestHandler) FlowStateChange(
	ctx context.Context,
	req *protos.FlowStateChangeRequest,
) (*protos.FlowStateChangeResponse, APIError) {
	logs := slog.String(string(shared.FlowNameKey), req.FlowJobName)
	slog.InfoContext(ctx, "FlowStateChange called", logs, slog.Any("req", req))
	if underMaintenance, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil); err != nil {
		slog.ErrorContext(ctx, "unable to check maintenance mode", logs, slog.Any("error", err))
		return nil, NewInternalApiError(fmt.Errorf("unable to check maintenance mode: %w", err))
	} else if underMaintenance {
		slog.WarnContext(ctx, "Flow state change request denied due to maintenance", logs)
		return nil, NewUnavailableApiError(ErrUnderMaintenance)
	}

	workflowID, err := h.getWorkflowID(ctx, req.FlowJobName)
	if err != nil {
		slog.ErrorContext(ctx, "[flow-state-change] unable to get workflowID", logs, slog.Any("error", err))
		if _, ok := errors.AsType[*exceptions.NotFoundError](err); ok {
			return nil, NewNotFoundApiError(fmt.Errorf("flow %s not found", req.FlowJobName))
		}
		return nil, NewInternalApiError(fmt.Errorf("unable to get workflowID: %w", err))
	}
	currState, err := h.getWorkflowStatus(ctx, workflowID)
	if err != nil {
		slog.ErrorContext(ctx, "[flow-state-change] unable to get workflow status", logs, slog.Any("error", err))
		return nil, NewInternalApiError(err)
	}

	if req.Drain {
		if req.RequestedFlowState != protos.FlowStatus_STATUS_PAUSED {
			return nil, NewInvalidArgumentApiError(fmt.Errorf(
				"drain requires a pause request",
			))
		}
		if req.FlowConfigUpdate != nil {
			return nil, NewInvalidArgumentApiError(fmt.Errorf(
				"drain requires a pause request without config updates",
			))
		}
		if currState != protos.FlowStatus_STATUS_PAUSED &&
			currState != protos.FlowStatus_STATUS_RUNNING {
			return nil, NewInvalidArgumentApiError(fmt.Errorf(
				"drain requires a running or paused CDC mirror",
			))
		}
		isCDC, err := h.isCDCFlow(ctx, req.FlowJobName)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		if !isCDC {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("drain requires a PostgreSQL to ClickHouse CDC mirror"))
		}
		cfg, err := h.getFlowConfigFromCatalog(ctx, req.FlowJobName)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		sourceType, err := connectors.LoadPeerType(ctx, h.pool, cfg.SourceName)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		destinationType, err := connectors.LoadPeerType(ctx, h.pool, cfg.DestinationName)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		if sourceType != protos.DBType_POSTGRES || destinationType != protos.DBType_CLICKHOUSE {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("drain requires a PostgreSQL to ClickHouse CDC mirror"))
		}
	}

	if cdcUpdate := req.FlowConfigUpdate.GetCdcFlowConfigUpdate(); cdcUpdate != nil {
		if err := internal.ValidateEnv(cdcUpdate.UpdatedEnv); err != nil {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid settings override: %w", err))
		}
		if cronExpr := cdcUpdate.GetQueryCdc().GetSyncCron(); cronExpr != "" {
			if _, err := common.ParseSyncCron(cronExpr); err != nil {
				return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid sync_cron %q: %w", cronExpr, err))
			}
		}
		tablesToNormalize := slices.Concat(cdcUpdate.AdditionalTables, cdcUpdate.ResyncTables)
		for _, tm := range tablesToNormalize {
			structured.NormalizeStructuredIngestionTypes(tm.StructuredIngestionConfig, tm.Columns)
		}
		if len(cdcUpdate.AdditionalTables) > 0 {
			if apiErr := h.checkCDCFlowPayloadSizeForTableAddition(ctx, workflowID, cdcUpdate); apiErr != nil {
				return nil, apiErr
			}
			config, err := h.getFlowConfigFromCatalog(ctx, req.FlowJobName)
			if err != nil {
				return nil, NewInternalApiError(fmt.Errorf("unable to get flow config: %w", err))
			}
			additionConfig := pconv.FlowConnectionConfigsToCore(config)
			additionConfig.TableMappings = cdcUpdate.AdditionalTables
			if apiErr := h.checkAdditionalTables(ctx, additionConfig); apiErr != nil {
				return nil, apiErr
			}
		}
		if len(cdcUpdate.ResyncTables) > 0 {
			if currState != protos.FlowStatus_STATUS_PAUSED {
				return nil, NewInvalidArgumentApiError(fmt.Errorf("table-level resync requires the mirror to be paused"))
			}
			if apiErr := h.validateTableResync(ctx, req.FlowJobName, cdcUpdate); apiErr != nil {
				return nil, apiErr
			}
		}
	}

	configUpdateSignaled := false
	if req.FlowConfigUpdate != nil && req.FlowConfigUpdate.GetCdcFlowConfigUpdate() != nil &&
		// Don't allow config updates if the flow is already in a terminal state since it can lead to confusion
		//  where the config is updated but the flow is not reflecting those changes since it's already completed/failed
		(currState != protos.FlowStatus_STATUS_TERMINATED &&
			currState != protos.FlowStatus_STATUS_TERMINATING &&
			currState != protos.FlowStatus_STATUS_FAILED &&
			currState != protos.FlowStatus_STATUS_COMPLETED) {
		configUpdateSignaled = true
		if err := model.CDCDynamicPropertiesSignal.SignalClientWorkflow(
			ctx,
			h.temporalClient,
			workflowID,
			"",
			req.FlowConfigUpdate.GetCdcFlowConfigUpdate(),
		); err != nil {
			slog.ErrorContext(ctx, "unable to signal workflow update", logs, slog.Any("error", err))
			return nil, NewInternalApiError(fmt.Errorf("unable to signal workflow update: %w", err))
		}
		telemetry.LogActivityStartFlowConfigUpdate(ctx, req.FlowJobName, req.FlowConfigUpdate.GetCdcFlowConfigUpdate())
		h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Flow config update signaled")
	}

	slog.InfoContext(ctx, "[flow-state-change] received request", logs,
		slog.Any("requestedFlowState", req.RequestedFlowState), slog.Any("currState", currState))
	// req.Drain here can only be true if `req.RequestedFlowState == protos.FlowStatus_STATUS_PAUSED`
	if req.RequestedFlowState != currState || req.Drain {
		var changeErr error
		switch req.RequestedFlowState {
		case protos.FlowStatus_STATUS_PAUSED:
			if currState == protos.FlowStatus_STATUS_RUNNING ||
				currState == protos.FlowStatus_STATUS_DRAINING ||
				currState == protos.FlowStatus_STATUS_PAUSED {
				if req.Drain {
					changeErr = model.FlowSignalStateChange.SignalClientWorkflow(ctx, h.temporalClient, workflowID, "", req)
				} else {
					changeErr = model.FlowSignal.SignalClientWorkflow(ctx, h.temporalClient, workflowID, "", model.PauseSignal)
				}
				if changeErr == nil {
					telemetry.LogActivityPauseFlow(ctx, req.FlowJobName)
					h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Mirror pause signaled")
				}
			}
		case protos.FlowStatus_STATUS_RUNNING:
			if currState == protos.FlowStatus_STATUS_PAUSED || currState == protos.FlowStatus_STATUS_DRAINING {
				// A paused mirror resumes on its own once it has processed the config update. Resuming it here
				// as well could skip the update, or resume the mirror after a table resync failed.
				// A draining mirror does not stop draining for a config update, so it always needs the resume signal.
				if currState == protos.FlowStatus_STATUS_DRAINING || !configUpdateSignaled {
					changeErr = model.FlowSignal.SignalClientWorkflow(ctx, h.temporalClient, workflowID, "", model.NoopSignal)
				}
				if changeErr == nil {
					telemetry.LogActivityResumeFlow(ctx, req.FlowJobName)
					h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Mirror resume signaled")
				}
			}
		case protos.FlowStatus_STATUS_RESYNC:
			if currState == protos.FlowStatus_STATUS_COMPLETED || currState == protos.FlowStatus_STATUS_FAILED {
				changeErr = h.resyncByRecreatingFlow(ctx, req.FlowJobName, req.DropMirrorStats,
					req.FlowConfigUpdate.GetCdcFlowConfigUpdate())
				if changeErr == nil {
					telemetry.LogActivityResyncFlow(ctx, req.FlowJobName)
					h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Mirror resync signaled")
				}
			} else if isCDC, err := h.isCDCFlow(ctx, req.FlowJobName); err != nil {
				return nil, NewInternalApiError(fmt.Errorf("unable to determine if mirror is cdc: %w", err))
			} else if !isCDC {
				return nil, NewInvalidArgumentApiError(fmt.Errorf("resync is only supported for CDC mirrors"))
			} else {
				slog.InfoContext(ctx, "resync requested for cdc flow", logs)
				// getting config before dropping the flow since the flow entry is deleted unconditionally
				config, err := h.getFlowConfigFromCatalog(ctx, req.FlowJobName)
				if err != nil {
					return nil, NewInternalApiError(fmt.Errorf("unable to get flow config: %w", err))
				}

				config.Resync = true
				config.DoInitialSnapshot = true

				// validate mirror first because once the mirror is dropped, there's no going back
				// Note: We do not validate snapshot parameters (SnapshotNumRowsPerPartition, etc)
				if _, err := h.ValidateCDCMirror(ctx, &protos.CreateCDCFlowRequest{
					ConnectionConfigs: config,
				}); err != nil {
					return nil, err
				}
				changeErr = model.FlowSignalStateChange.SignalClientWorkflow(ctx, h.temporalClient, workflowID, "", req)
				if changeErr == nil {
					telemetry.LogActivityResyncFlow(ctx, req.FlowJobName)
					h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Mirror resync signaled")
				}
			}
		case protos.FlowStatus_STATUS_TERMINATING, protos.FlowStatus_STATUS_TERMINATED:
			if currState != protos.FlowStatus_STATUS_TERMINATED && currState != protos.FlowStatus_STATUS_TERMINATING {
				switch currState {
				case protos.FlowStatus_STATUS_COMPLETED:
					changeErr = h.dropFlow(ctx, req.FlowJobName, req.DropMirrorStats)
				case protos.FlowStatus_STATUS_FAILED:
					changeErr = h.shutdownFlow(ctx, req.FlowJobName, req.DropMirrorStats, req.SkipDestinationDrop)
				default:
					changeErr = model.FlowSignalStateChange.SignalClientWorkflow(ctx, h.temporalClient, workflowID, "", req)
				}
				if changeErr == nil {
					telemetry.LogActivityTerminateFlow(ctx, req.FlowJobName)
					h.alerter.LogFlowInfo(ctx, req.FlowJobName, "Mirror termination signaled")
				}
			}
		default:
			slog.ErrorContext(ctx, "illegal state change requested", logs, slog.Any("requestedFlowState", req.RequestedFlowState),
				slog.Any("currState", currState))
			return nil, NewInvalidArgumentApiError(fmt.Errorf("illegal state change requested: %v, current state is: %v",
				req.RequestedFlowState, currState))
		}
		if changeErr != nil {
			slog.ErrorContext(ctx, "unable to signal workflow", logs, slog.Any("error", changeErr))
			// Preserve typed API errors
			if apiErr, ok := changeErr.(APIError); ok {
				return nil, apiErr
			}
			return nil, NewInternalApiError(fmt.Errorf("unable to signal workflow: %w", changeErr))
		}
	}

	return &protos.FlowStateChangeResponse{}, nil
}

func (h *FlowRequestHandler) handleCancelWorkflow(ctx context.Context, workflowID, runID string) error {
	ctxWithTimeout, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	errLatch := concurrency.NewLatch[error]()
	go func() {
		errLatch.Set(h.temporalClient.CancelWorkflow(ctxWithTimeout, workflowID, runID))
	}()

	select {
	case <-errLatch.Chan():
		if err := errLatch.Wait(); err != nil &&
			err.Error() != "workflow execution already completed" && !strings.HasPrefix(err.Error(), "workflow not found for ID:") {
			slog.ErrorContext(ctx, "unable to cancel PeerFlow workflow. Attempting to terminate.", slog.Any("error", err))
			if err := h.temporalClient.TerminateWorkflow(ctx, workflowID, runID, "workflow did not cancel in time."); err != nil {
				return fmt.Errorf("unable to terminate PeerFlow workflow: %w", err)
			}
		}
	case <-time.After(1 * time.Minute):
		slog.ErrorContext(ctx,
			"Timeout reached while trying to cancel PeerFlow workflow. Attempting to terminate.", slog.String("workflowId", workflowID))
		terminationReason := fmt.Sprintf("workflow %s did not cancel in time.", workflowID)
		if err := h.temporalClient.TerminateWorkflow(ctx, workflowID, runID, terminationReason); err != nil {
			return fmt.Errorf("unable to terminate PeerFlow workflow: %w", err)
		}
	}

	return nil
}

func (h *FlowRequestHandler) CreatePeer(
	ctx context.Context,
	req *protos.CreatePeerRequest,
) (*protos.CreatePeerResponse, APIError) {
	if !req.DisableValidation {
		status, validateErr := h.ValidatePeer(ctx, &protos.ValidatePeerRequest{Peer: req.Peer})
		if validateErr != nil {
			return nil, validateErr
		}
		if status.Status != protos.ValidatePeerStatus_VALID {
			return &protos.CreatePeerResponse{
				Status:  protos.CreatePeerStatus_FAILED,
				Message: status.Message,
			}, NewFailedPreconditionApiError(errors.New(status.Message))
		}
	}

	created, err := utils.CreatePeerNoValidate(ctx, h.pool, req.Peer, req.AllowUpdate)
	if err != nil {
		return nil, NewInternalApiError(err)
	}
	telemetry.LogActivityCreatePeer(ctx)
	return created, nil
}

func (h *FlowRequestHandler) DropPeer(
	ctx context.Context,
	req *protos.DropPeerRequest,
) (*protos.DropPeerResponse, APIError) {
	if req.PeerName == "" {
		return nil, NewNotFoundApiError(fmt.Errorf("peer %s not found", req.PeerName))
	}

	// Check if peer name is in flows table
	peerID, err := h.getPeerID(ctx, req.PeerName)
	if err != nil {
		return nil, NewFailedPreconditionApiError(fmt.Errorf("failed to obtain peer ID for peer %s: %w", req.PeerName, err))
	}

	var inMirror pgtype.Int8
	if queryErr := h.pool.QueryRow(ctx,
		"SELECT COUNT(*) FROM flows WHERE source_peer=$1 or destination_peer=$1", peerID,
	).Scan(&inMirror); queryErr != nil {
		return nil, NewInternalApiError(fmt.Errorf("failed to check for existing mirrors with peer %s: %w", req.PeerName, queryErr))
	}

	if inMirror.Int64 != 0 {
		return nil, NewFailedPreconditionApiError(fmt.Errorf("peer %s is currently involved in an ongoing mirror", req.PeerName))
	}

	if _, delErr := h.pool.Exec(ctx, "DELETE FROM peers WHERE name = $1", req.PeerName); delErr != nil {
		return nil, NewInternalApiError(fmt.Errorf("failed to delete peer %s from metadata table: %w", req.PeerName, delErr))
	}
	telemetry.LogActivityDropPeer(ctx)
	return &protos.DropPeerResponse{}, nil
}

func (h *FlowRequestHandler) getWorkflowID(ctx context.Context, flowJobName string) (string, error) {
	q := "SELECT workflow_id FROM flows WHERE name = $1"
	var workflowID string
	if err := h.pool.QueryRow(ctx, q, flowJobName).Scan(&workflowID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", exceptions.NewNotFoundError(fmt.Errorf("flow job %s not found", flowJobName))
		}
		return "", fmt.Errorf("unable to get workflowID for flow job %s: %w", flowJobName, err)
	}

	return workflowID, nil
}

func (h *FlowRequestHandler) validateTableResync(
	ctx context.Context,
	flowName string,
	cdcUpdate *protos.CDCFlowConfigUpdate,
) APIError {
	config, err := h.getFlowConfigFromCatalog(ctx, flowName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("unable to get flow config: %w", err))
	}
	dstType, err := connectors.LoadPeerType(ctx, h.pool, config.DestinationName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("unable to get destination peer type: %w", err))
	}
	if dstType != protos.DBType_CLICKHOUSE {
		return NewInvalidArgumentApiError(
			fmt.Errorf("table resync is only supported for ClickHouse destinations, got %s", dstType))
	}
	if err := internal.ValidateResyncTables(config.TableMappings, cdcUpdate); err != nil {
		return NewInvalidArgumentApiError(err)
	}
	if sourceSchemaAsDestinationColumn, err := internal.PeerDBSourceSchemaAsDestinationColumn(ctx, config.Env); err != nil {
		return NewInternalApiError(err)
	} else if sourceSchemaAsDestinationColumn {
		return NewInvalidArgumentApiError(
			errors.New("table resync is not supported when PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN is enabled"))
	}

	resyncConfig := internal.BuildTableResyncConfig(pconv.FlowConnectionConfigsToCore(config), cdcUpdate.ResyncTables)
	// snapshot-only mirrors skip CDC checks, but we want to make sure that after the resync the mirror can continue CDC
	resyncConfig.InitialSnapshotOnly = false
	_, apiErr := h.validateCDCMirrorImpl(ctx, resyncConfig, false, true)
	return apiErr
}

func (h *FlowRequestHandler) resyncByRecreatingFlow(
	ctx context.Context,
	flowName string,
	dropStats bool,
	cdcConfigUpdate *protos.CDCFlowConfigUpdate,
) error {
	if underMaintenance, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil); err != nil {
		return fmt.Errorf("unable to get maintenance mode status: %w", err)
	} else if underMaintenance {
		return ErrUnderMaintenance
	}

	isCDC, err := h.isCDCFlow(ctx, flowName)
	if err != nil {
		return err
	}
	if !isCDC {
		return fmt.Errorf("resync is only supported for CDC mirrors")
	}
	// getting config before dropping the flow since the flow entry is deleted unconditionally
	config, err := h.getFlowConfigFromCatalog(ctx, flowName)
	if err != nil {
		return err
	}
	// getting tags before dropping the flow since the flow entry is deleted unconditionally
	tags, err := alerting.GetTags(ctx, h.pool, flowName)
	if err != nil {
		return err
	}

	config.Resync = true
	config.DoInitialSnapshot = true
	configCore := pconv.FlowConnectionConfigsToCore(config)
	internal.ApplySnapshotConfigOverrides(configCore, cdcConfigUpdate)

	// validate mirror first because once the mirror is dropped, there's no going back
	if _, err := h.validateCDCMirrorImpl(ctx, configCore, false, false); err != nil {
		return err
	}

	if err := h.shutdownFlow(ctx, flowName, dropStats, false); err != nil {
		return err
	}

	workflowID := getWorkflowID(config.FlowJobName)
	if _, err := h.createCDCFlow(ctx, configCore, workflowID); err != nil {
		return err
	}

	if err := alerting.UpdateTags(ctx, h.pool, flowName, tags); err != nil {
		slog.WarnContext(ctx, "unable to restore tags after resync", slog.Any("error", err))
	}
	return nil
}

func (h *FlowRequestHandler) GetInstanceInfo(ctx context.Context, in *protos.InstanceInfoRequest) (*protos.InstanceInfoResponse, APIError) {
	enabled, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil)
	if err != nil {
		slog.ErrorContext(ctx, "unable to get maintenance mode status", slog.Any("error", err))
		return &protos.InstanceInfoResponse{
			Status: protos.InstanceStatus_INSTANCE_STATUS_UNKNOWN,
		}, nil
	}
	if enabled {
		return &protos.InstanceInfoResponse{
			Status: protos.InstanceStatus_INSTANCE_STATUS_MAINTENANCE,
		}, nil
	}
	return &protos.InstanceInfoResponse{
		Status: protos.InstanceStatus_INSTANCE_STATUS_READY,
	}, nil
}

func (h *FlowRequestHandler) Maintenance(ctx context.Context, in *protos.MaintenanceRequest) (*protos.MaintenanceResponse, APIError) {
	taskQueueId := shared.MaintenanceFlowTaskQueue
	if in.UsePeerflowTaskQueue {
		taskQueueId = shared.PeerFlowTaskQueue
	}
	switch in.Status {
	case protos.MaintenanceStatus_MAINTENANCE_STATUS_START:
		workflowRun, err := peerflow.RunStartMaintenanceWorkflow(ctx, h.temporalClient, &protos.StartMaintenanceFlowInput{}, taskQueueId)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		return &protos.MaintenanceResponse{
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
		}, nil
	case protos.MaintenanceStatus_MAINTENANCE_STATUS_END:
		workflowRun, err := peerflow.RunEndMaintenanceWorkflow(ctx, h.temporalClient, &protos.EndMaintenanceFlowInput{}, taskQueueId)
		if err != nil {
			return nil, NewInternalApiError(err)
		}
		return &protos.MaintenanceResponse{
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
		}, nil
	}
	return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid maintenance status"))
}

type maintenanceWorkflowType string

const (
	startMaintenanceWorkflowType maintenanceWorkflowType = "start-maintenance"
	endMaintenanceWorkflowType   maintenanceWorkflowType = "end-maintenance"
)

func (h *FlowRequestHandler) GetMaintenanceStatus(
	ctx context.Context,
	in *protos.MaintenanceStatusRequest,
) (*protos.MaintenanceStatusResponse, APIError) {
	// Check if maintenance mode is enabled via dynamic setting
	maintenanceModeEnabled, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil)
	if err != nil {
		return nil, NewInternalApiError(fmt.Errorf("failed to check maintenance mode: %w", err))
	}

	// Check for running maintenance workflows
	// Check if StartMaintenanceWorkflow is running and collect activity details
	var pendingActivities []*protos.MaintenanceActivityDetails
	startDesc, startWorkflowRunning, err := h.isMaintenanceWorkflowRunning(ctx, startMaintenanceWorkflowType)
	if err == nil && startWorkflowRunning {
		pendingActivities = append(pendingActivities, extractPendingActivities(startDesc)...)
	}

	// Check if EndMaintenanceWorkflow is running and collect activity details
	endDesc, endWorkflowRunning, err := h.isMaintenanceWorkflowRunning(ctx, endMaintenanceWorkflowType)
	if err == nil && endWorkflowRunning {
		pendingActivities = append(pendingActivities, extractPendingActivities(endDesc)...)
	}

	// Determine overall maintenance status and phase
	maintenanceRunning := startWorkflowRunning || endWorkflowRunning || maintenanceModeEnabled
	var phase protos.MaintenancePhase

	if startWorkflowRunning {
		phase = protos.MaintenancePhase_MAINTENANCE_PHASE_START_MAINTENANCE
	} else if endWorkflowRunning {
		phase = protos.MaintenancePhase_MAINTENANCE_PHASE_END_MAINTENANCE
	} else if maintenanceModeEnabled {
		phase = protos.MaintenancePhase_MAINTENANCE_PHASE_MAINTENANCE_MODE_ENABLED
	} else {
		phase = protos.MaintenancePhase_MAINTENANCE_PHASE_UNKNOWN
	}

	return &protos.MaintenanceStatusResponse{
		MaintenanceRunning: maintenanceRunning,
		Phase:              phase,
		PendingActivities:  pendingActivities,
	}, nil
}

func getMaintenanceWorkflowID(workflowType maintenanceWorkflowType) string {
	workflowID := string(workflowType)
	if deploymentUID := internal.PeerDBDeploymentUID(); deploymentUID != "" {
		workflowID += "-" + deploymentUID
	}
	return workflowID
}

// isMaintenanceWorkflowRunning checks if the given maintenance workflow type is currently running
func (h *FlowRequestHandler) isMaintenanceWorkflowRunning(
	ctx context.Context,
	wfType maintenanceWorkflowType,
) (*workflowservice.DescribeWorkflowExecutionResponse, bool, error) {
	startWorkflowID := getMaintenanceWorkflowID(wfType)

	description, err := h.temporalClient.DescribeWorkflow(ctx, startWorkflowID, "")
	if err != nil {
		return nil, false, err
	}
	desc := description.RawResponse

	isRunning := desc.WorkflowExecutionInfo != nil && desc.WorkflowExecutionInfo.Status == tEnums.WORKFLOW_EXECUTION_STATUS_RUNNING
	return desc, isRunning, nil
}

// extractPendingActivities extracts pending activity details from a workflow execution description
func extractPendingActivities(desc *workflowservice.DescribeWorkflowExecutionResponse) []*protos.MaintenanceActivityDetails {
	activities := make([]*protos.MaintenanceActivityDetails, len(desc.PendingActivities))

	if desc.WorkflowExecutionInfo == nil {
		return activities
	}

	// Extract pending activities from the execution info
	for i, task := range desc.PendingActivities {
		activityDetail := &protos.MaintenanceActivityDetails{
			ActivityName: task.ActivityType.Name,
			ActivityId:   task.ActivityId,
		}

		// Calculate duration if start time is available
		if task.ScheduledTime != nil {
			startTime := task.ScheduledTime.AsTime()
			duration := time.Since(startTime)
			activityDetail.ActivityDuration = durationpb.New(duration)
		}

		activityDetail.LastHeartbeat = task.LastHeartbeatTime

		// Set all heartbeat payloads if available
		if task.HeartbeatDetails != nil && len(task.HeartbeatDetails.Payloads) > 0 {
			// Convert all payloads to strings
			for _, payload := range task.HeartbeatDetails.Payloads {
				if payload != nil {
					activityDetail.HeartbeatPayloads = append(activityDetail.HeartbeatPayloads, string(payload.Data))
				}
			}
		}

		activities[i] = activityDetail
	}

	return activities
}

// SkipSnapshotWaitFlows sends a signal to skip snapshot wait for the specified flows if StartMaintenanceWorkflow is running
func (h *FlowRequestHandler) SkipSnapshotWaitFlows(
	ctx context.Context,
	in *protos.SkipSnapshotWaitFlowsRequest,
) (*protos.SkipSnapshotWaitFlowsResponse, APIError) {
	// Check if StartMaintenanceWorkflow is running
	_, isRunning, err := h.isMaintenanceWorkflowRunning(ctx, startMaintenanceWorkflowType)
	if err != nil {
		return &protos.SkipSnapshotWaitFlowsResponse{
			SignalSent: false,
			Message:    "Failed to check StartMaintenanceWorkflow status: " + err.Error(),
		}, NewInternalApiError(fmt.Errorf("failed to check StartMaintenanceWorkflow status: %w", err))
	}

	if !isRunning {
		return &protos.SkipSnapshotWaitFlowsResponse{
			SignalSent: false,
			Message:    "StartMaintenanceWorkflow is not currently running",
		}, NewInternalApiError(fmt.Errorf("StartMaintenanceWorkflow is not currently running"))
	}

	// Send the signal with the list of flow names using StartMaintenanceSignal
	startWorkflowID := getMaintenanceWorkflowID(startMaintenanceWorkflowType)

	// Create the signal payload
	signalPayload := &protos.StartMaintenanceSignal{
		SkippedSnapshotWaitFlows: in.FlowNames,
	}

	err = model.StartMaintenanceSignal.SignalClientWorkflow(ctx, h.temporalClient, startWorkflowID, "", signalPayload)
	if err != nil {
		return &protos.SkipSnapshotWaitFlowsResponse{
			SignalSent: false,
			Message:    "Failed to send signal: " + err.Error(),
		}, NewInternalApiError(fmt.Errorf("failed to send signal: %w", err))
	}

	telemetry.LogActivitySkipSnapshotWaitFlows(ctx)
	return &protos.SkipSnapshotWaitFlowsResponse{
		SignalSent: true,
		Message:    fmt.Sprintf("Successfully sent skipped_snapshot_wait_flows signal for %d flows", len(in.FlowNames)),
	}, nil
}
