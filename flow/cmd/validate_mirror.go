package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connmongo "github.com/PeerDB-io/peerdb/flow/connectors/mongo"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils/structured"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	chvalidate "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/proto_conversions"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type flagConstraint struct {
	ErrorMessage  string
	AffectedTypes []types.QValueKind
}

var FlagConstraints = map[string]flagConstraint{
	shared.Flag_ClickHouseTime64Enabled: {
		AffectedTypes: []types.QValueKind{types.QValueKindTime, types.QValueKindTimeTZ},
		ErrorMessage: "mirror uses time/timetz columns that require ClickHouse setting 'enable_time_time64_type';" +
			" re-enable it or recreate the mirror",
	},
}

func (h *FlowRequestHandler) ValidateCDCMirror(
	ctx context.Context, req *protos.CreateCDCFlowRequest,
) (*protos.ValidateCDCMirrorResponse, APIError) {
	if req.ConnectionConfigs != nil {
		if err := internal.ValidateEnv(req.ConnectionConfigs.Env); err != nil {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid settings override: %w", err))
		}
		if internalVersion, err := internal.PeerDBForceInternalVersion(ctx, req.ConnectionConfigs.Env); err != nil {
			return nil, NewInternalApiError(err)
		} else {
			req.ConnectionConfigs.Version = internalVersion
		}
	}
	flowConnectionConfigsCore := proto_conversions.FlowConnectionConfigsToCore(req.ConnectionConfigs)
	return h.validateCDCMirrorImpl(ctx, flowConnectionConfigsCore, false, !flowConnectionConfigsCore.Resync)
}

func (h *FlowRequestHandler) validateCDCMirrorImpl(
	ctx context.Context, connectionConfigs *protos.FlowConnectionConfigsCore, idempotent bool, validateTableSettings bool,
) (*protos.ValidateCDCMirrorResponse, APIError) {
	ctx = context.WithValue(ctx, shared.FlowNameKey, connectionConfigs.FlowJobName)
	underMaintenance, err := internal.PeerDBMaintenanceModeEnabled(ctx, nil)
	if err != nil {
		return nil, NewInternalApiError(fmt.Errorf("unable to load dynamic config: %w", err))
	}

	if underMaintenance {
		slog.WarnContext(ctx, "Validate request denied due to maintenance", "flowName", connectionConfigs.FlowJobName)
		return nil, NewUnderMaintenanceApiError()
	}

	// Skip mirror existence check when idempotent (for managed creates)
	if !idempotent && !connectionConfigs.Resync {
		mirrorExists, existCheckErr := h.checkIfMirrorNameExists(ctx, connectionConfigs.FlowJobName)
		if existCheckErr != nil {
			return nil, NewInternalApiError(fmt.Errorf("failed to check if mirror name exists: %w", existCheckErr))
		}

		if mirrorExists {
			return nil, NewAlreadyExistsApiError(
				fmt.Errorf("mirror with name %s already exists", connectionConfigs.FlowJobName),
				NewMirrorErrorInfo(map[string]string{
					common.ErrorMetadataOffendingField: "flow_job_name",
				}))
		}
	}

	if connectionConfigs.Resync {
		if apiErr := h.checkFlagsCompatibility(ctx, connectionConfigs); apiErr != nil {
			return nil, apiErr
		}
	}

	if connectionConfigs == nil {
		return nil, NewInvalidArgumentApiError(fmt.Errorf("connection configs is nil"))
	}

	if !connectionConfigs.DoInitialSnapshot && connectionConfigs.InitialSnapshotOnly {
		return nil, NewInvalidArgumentApiError(
			fmt.Errorf("invalid config: initial_snapshot_only is true but do_initial_snapshot is false"))
	}

	if cronExpr := connectionConfigs.GetBigqueryCdcConfig().GetQueryCdc().GetSyncCron(); cronExpr != "" {
		if _, err := common.ParseSyncCron(cronExpr); err != nil {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("invalid sync_cron %q: %w", cronExpr, err),
				NewMirrorErrorInfo(map[string]string{
					common.ErrorMetadataOffendingField: "sync_cron",
				}))
		}
	}

	if apiErr := h.checkReplicateDDL(ctx, connectionConfigs); apiErr != nil {
		return nil, apiErr
	}

	if apiErr := h.checkTableMappings(ctx, connectionConfigs); apiErr != nil {
		return nil, apiErr
	}

	if apiErr := h.checkBigQueryCDCDestination(ctx, connectionConfigs); apiErr != nil {
		return nil, apiErr
	}

	if apiErr := h.checkSourcePeerReuse(ctx, connectionConfigs); apiErr != nil {
		return nil, apiErr
	}

	srcConn, srcClose, err := connectors.GetByNameAs[connectors.MirrorSourceValidationConnector](
		ctx, connectionConfigs.Env, h.pool, connectionConfigs.SourceName,
	)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil, NewUnimplementedApiError(fmt.Errorf("connector is not a supported source type"))
		}
		return nil, NewFailedPreconditionApiError(fmt.Errorf("failed to create source connector: %s", err))
	}
	defer srcClose(ctx)

	if err := srcConn.ValidateMirrorSource(ctx, connectionConfigs); err != nil {
		if missing, ok := errors.AsType[*common.SourceTablesMissingError](err); ok {
			return nil, NewFailedPreconditionApiError(
				missing,
				NewSourceTableMissingErrorDetails(missing.Tables)...)
		}
		if notInPub, ok := errors.AsType[*common.TablesNotInPublicationError](err); ok {
			return nil, NewFailedPreconditionApiError(
				notInPub,
				NewTablesNotInPublicationErrorDetails(notInPub.Publication, notInPub.Tables)...)
		}
		if replicaIdErr, ok := errors.AsType[*common.ReplicaIdentifierInUseError](err); ok {
			// Beyond other PeerDB mirrors, a replica id must not be already
			// registered at source.
			// We only enforce this check if the mirror doesn't already exist as
			// a resync in that case might happen while the mirror is not paused thus
			// detecting the same mirror as a conflict.
			if mirrorExists, err := h.checkIfMirrorNameExists(ctx, connectionConfigs.FlowJobName); err != nil {
				return nil, NewInternalApiError(
					fmt.Errorf("failed to check if mirror name exists: %w", err))
			} else if !mirrorExists {
				return nil, NewFailedPreconditionApiError(
					fmt.Errorf("source peer %q pins a replica id = %s, which is already in use by a replica registered on the source database",
						connectionConfigs.SourceName, replicaIdErr.Id),
					NewMirrorErrorInfo(map[string]string{
						common.ErrorMetadataOffendingField: "source_name",
					}))
			}
		} else {
			return nil, NewFailedPreconditionApiError(
				fmt.Errorf("failed to validate source connector %s: %w", connectionConfigs.SourceName, err))
		}
	}

	dstConn, dstClose, err := connectors.GetByNameAs[connectors.MirrorDestinationValidationConnector](
		ctx, connectionConfigs.Env, h.pool, connectionConfigs.DestinationName,
	)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return &protos.ValidateCDCMirrorResponse{}, nil
		}
		return nil, NewFailedPreconditionApiError(fmt.Errorf("failed to create destination connector: %w", err))
	}
	defer dstClose(ctx)

	if tableValidationConn, ok := dstConn.(connectors.DestinationTableValidationConnector); ok {
		if err := tableValidationConn.ValidateDestinationTables(ctx, connectionConfigs.TableMappings); err != nil {
			return nil, NewInvalidArgumentApiError(err)
		}
	}

	var tableSchemaMap map[string]*protos.TableSchema
	if validateTableSettings {
		var getTableSchemaError error
		tableSchemaMap, getTableSchemaError = srcConn.GetTableSchema(ctx, connectionConfigs.Env, connectionConfigs.Version,
			connectionConfigs.System, connectionConfigs.TableMappings)
		if getTableSchemaError != nil {
			return nil, NewFailedPreconditionApiError(fmt.Errorf("failed to get source table schema: %w", getTableSchemaError))
		}
	}
	if err := dstConn.ValidateMirrorDestination(ctx, connectionConfigs, tableSchemaMap); err != nil {
		return nil, NewFailedPreconditionApiError(
			fmt.Errorf("failed to validate destination connector %s: %w", connectionConfigs.DestinationName, err))
	}

	return &protos.ValidateCDCMirrorResponse{}, nil
}

// checkReplicateDDL accepts replicate_ddl only for Postgres to Postgres CDC mirrors that can
// reproduce the source schema on the destination.
func (h *FlowRequestHandler) checkReplicateDDL(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) APIError {
	if !cfg.GetPostgresCdcConfig().GetReplicateDdl() {
		return nil
	}
	replicateDDLField := NewMirrorErrorInfo(map[string]string{common.ErrorMetadataOffendingField: "replicate_ddl"})
	enabled, err := internal.PeerDBPGDDLReplication(ctx, cfg.Env)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("unable to load dynamic config: %w", err))
	}
	if !enabled {
		return NewFailedPreconditionApiError(
			errors.New("DDL replication is not enabled on this PeerDB (PEERDB_PG_DDL_REPLICATION)"), replicateDDLField)
	}
	for _, peer := range []string{cfg.SourceName, cfg.DestinationName} {
		peerType, err := connectors.LoadPeerType(ctx, h.pool, peer)
		if err != nil {
			return NewFailedPreconditionApiError(fmt.Errorf("failed to load peer %s: %w", peer, err))
		}
		if peerType != protos.DBType_POSTGRES {
			return NewInvalidArgumentApiError(
				errors.New("replicate_ddl is only supported for mirrors from Postgres to Postgres"), replicateDDLField)
		}
	}
	if cfg.InitialSnapshotOnly {
		return NewInvalidArgumentApiError(
			errors.New("replicate_ddl needs CDC, it cannot be used with initial_snapshot_only"), replicateDDLField)
	}
	// replayed DDL fires the destination's event triggers like any other DDL, so with mirrors in
	// both directions every statement would come back to the database it started on
	reverse, err := h.reverseDDLMirror(ctx, cfg)
	if err != nil {
		return NewInternalApiError(err)
	}
	if reverse != "" {
		return NewFailedPreconditionApiError(fmt.Errorf(
			"mirror %s already replicates DDL from %s to %s; DDL can only be replicated in one direction between two peers",
			reverse, cfg.DestinationName, cfg.SourceName), replicateDDLField)
	}
	// replicated DDL creates source types on the destination, which the Q type system maps away
	if cfg.System != protos.TypeSystem_PG {
		return NewInvalidArgumentApiError(errors.New("replicate_ddl requires the PG type system"),
			NewMirrorErrorInfo(map[string]string{common.ErrorMetadataOffendingField: "system"}))
	}
	// replicated DDL changes indexes, constraints and the like, so the destination must start
	// as a copy of the source schema, not as tables PeerDB derived from it
	schemaDump, err := internal.PeerDBPGAutomatedSchemaDump(ctx, cfg.Env)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("unable to load dynamic config: %w", err))
	}
	if !schemaDump && !cfg.Resync {
		return NewInvalidArgumentApiError(
			errors.New("replicate_ddl requires PEERDB_PG_AUTOMATED_SCHEMA_DUMP=true"), replicateDDLField)
	}
	return nil
}

// reverseDDLMirror returns the name of a CDC mirror other than cfg's that replicates DDL from cfg's
// destination to cfg's source, or "" when there is none.
func (h *FlowRequestHandler) reverseDDLMirror(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) (string, error) {
	rows, err := h.pool.Query(ctx, `SELECT f.name, f.config_proto FROM flows f
		JOIN peers s ON s.id = f.source_peer JOIN peers d ON d.id = f.destination_peer
		WHERE s.name = $1 AND d.name = $2 AND f.name <> $3 AND f.config_proto IS NOT NULL AND f.query_string IS NULL`,
		cfg.DestinationName, cfg.SourceName, cfg.FlowJobName)
	if err != nil {
		return "", fmt.Errorf("failed to look for mirrors from %s to %s: %w", cfg.DestinationName, cfg.SourceName, err)
	}
	type flowRow struct {
		Name   string
		Config []byte
	}
	flows, err := pgx.CollectRows(rows, pgx.RowToStructByPos[flowRow])
	if err != nil {
		return "", fmt.Errorf("failed to look for mirrors from %s to %s: %w", cfg.DestinationName, cfg.SourceName, err)
	}
	for _, flow := range flows {
		var existing protos.FlowConnectionConfigsCore
		if err := proto.Unmarshal(flow.Config, &existing); err != nil {
			return "", fmt.Errorf("failed to unmarshal config for flow %s: %w", flow.Name, err)
		}
		if existing.GetPostgresCdcConfig().GetReplicateDdl() {
			return flow.Name, nil
		}
	}
	return "", nil
}

// checkBigQueryCDCDestination rejects BigQuery CDC mirrors whose destination is not ClickHouse:
// BigQuery has no streaming PullRecords, so only the query CDC sync path (ClickHouse) can consume it.
// Snapshot-only mirrors never reach the CDC path and are unaffected (do_initial_snapshot=false with
// initial_snapshot_only=true is already rejected earlier in validateCDCMirrorImpl).
func (h *FlowRequestHandler) checkBigQueryCDCDestination(
	ctx context.Context, cfg *protos.FlowConnectionConfigsCore,
) APIError {
	if cfg.GetBigqueryCdcConfig() == nil || cfg.InitialSnapshotOnly {
		return nil
	}

	dstType, err := connectors.LoadPeerType(ctx, h.pool, cfg.DestinationName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to load destination peer %s: %w", cfg.DestinationName, err))
	}
	if dstType != protos.DBType_CLICKHOUSE {
		return NewInvalidArgumentApiError(
			fmt.Errorf("BigQuery CDC requires a ClickHouse destination, but %s is %s", cfg.DestinationName, dstType))
	}
	return nil
}

// checkQRepTableConfig validates the per-table settings of a standalone QRep mirror, which replicates a
// single table, with the rules checkTableMappings applies to each of a CDC mirror's table mappings.
func (h *FlowRequestHandler) checkQRepTableConfig(ctx context.Context, cfg *protos.QRepConfig) APIError {
	peer, err := connectors.LoadPeer(ctx, h.pool, cfg.SourceName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to load source peer %s: %w", cfg.SourceName, err))
	}
	return checkSourceTableConfig(peer, cfg.WatermarkTable, cfg.StructuredIngestionConfig, cfg.Columns)
}

// checkTableMappings validates the per-table settings of a mirror's table mappings
func (h *FlowRequestHandler) checkTableMappings(
	ctx context.Context, cfg *protos.FlowConnectionConfigsCore,
) APIError {
	peer, err := connectors.LoadPeer(ctx, h.pool, cfg.SourceName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to load source peer %s: %w", cfg.SourceName, err))
	}

	for _, tm := range cfg.TableMappings {
		if apiErr := checkSourceTableConfig(
			peer, tm.SourceTableIdentifier, tm.StructuredIngestionConfig, tm.Columns,
		); apiErr != nil {
			return apiErr
		}
		if tm.MongoConfig != nil && peer.GetMongoConfig() == nil {
			return NewInvalidArgumentApiError(
				fmt.Errorf("table %s declares MongoDB settings but source peer %s is not MongoDB",
					tm.SourceTableIdentifier, peer.Name))
		}
	}

	return nil
}

// checkAdditionalTables validates the tables being added to a mirror, given as cfg's table mappings.
func (h *FlowRequestHandler) checkAdditionalTables(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) APIError {
	if apiErr := h.checkTableMappings(ctx, cfg); apiErr != nil {
		return apiErr
	}
	peer, err := connectors.LoadPeer(ctx, h.pool, cfg.SourceName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to load source peer %s: %w", cfg.SourceName, err))
	}
	if peer.Type == protos.DBType_MONGO {
		srcConn, srcClose, err := connectors.GetAs[*connmongo.MongoConnector](ctx, cfg.Env, peer)
		if err != nil {
			return NewFailedPreconditionApiError(fmt.Errorf("failed to create source connector: %w", err))
		}
		defer srcClose(ctx)
		if err := srcConn.ValidateCollections(ctx, cfg.TableMappings); err != nil {
			if missing, ok := errors.AsType[*common.SourceTablesMissingError](err); ok {
				return NewFailedPreconditionApiError(missing, NewSourceTableMissingErrorDetails(missing.Tables)...)
			}
			return NewFailedPreconditionApiError(
				fmt.Errorf("failed to validate source connector %s: %w", cfg.SourceName, err))
		}
		if err := srcConn.ValidateDeletePreimage(ctx, cfg.TableMappings); err != nil {
			return NewFailedPreconditionApiError(
				fmt.Errorf("failed to validate source connector %s: %w", cfg.SourceName, err))
		}
	}
	dstConn, dstClose, err := connectors.GetByNameAs[connectors.DestinationTableValidationConnector](
		ctx, cfg.Env, h.pool, cfg.DestinationName,
	)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil
		}
		return NewFailedPreconditionApiError(fmt.Errorf("failed to create destination connector: %w", err))
	}
	defer dstClose(ctx)
	if err := dstConn.ValidateDestinationTables(ctx, cfg.TableMappings); err != nil {
		return NewInvalidArgumentApiError(err)
	}
	return nil
}

// Temporal's default payload size limit, less a small buffer
const maxPayloadBytes = 2*1024*1024 - 1024

// checkCDCFlowPayloadSizeForTableAddition rejects a table addition when CDCFlowWorkflow's
// next run input would exceed Temporal's 2MB payload size limit
func (h *FlowRequestHandler) checkCDCFlowPayloadSizeForTableAddition(
	ctx context.Context, workflowID string, update *protos.CDCFlowConfigUpdate,
) APIError {
	cfg, err := h.getCDCWorkflowCfg(ctx, workflowID)
	if err != nil {
		return NewInternalApiError(err)
	}
	state, err := h.getCDCWorkflowState(ctx, workflowID)
	if err != nil {
		return NewInternalApiError(err)
	}

	// process added tables
	state.SyncFlowOptions.TableMappings = append(state.SyncFlowOptions.TableMappings, update.AdditionalTables...)
	if len(state.SyncFlowOptions.SrcTableIdNameMapping) > 0 {
		id := uint32(math.MaxUint32)
		for _, table := range update.AdditionalTables {
			state.SyncFlowOptions.SrcTableIdNameMapping[id] = table.SourceTableIdentifier
			id--
		}
	}

	// process removed tables
	if len(update.RemovedTables) > 0 {
		removedTablesMap := make(map[string]struct{}, len(update.RemovedTables))
		for _, table := range update.RemovedTables {
			removedTablesMap[table.SourceTableIdentifier] = struct{}{}
		}
		state.SyncFlowOptions.TableMappings = slices.DeleteFunc(state.SyncFlowOptions.TableMappings, func(table *protos.TableMapping) bool {
			_, removed := removedTablesMap[table.SourceTableIdentifier]
			return removed
		})
		maps.DeleteFunc(state.SyncFlowOptions.SrcTableIdNameMapping, func(_ uint32, source string) bool {
			_, removed := removedTablesMap[source]
			return removed
		})
	}

	payloads, err := converter.GetDefaultDataConverter().ToPayloads(cfg, state)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to encode workflow input: %w", err))
	}
	if proto.Size(payloads) > maxPayloadBytes {
		return NewInvalidArgumentApiError(fmt.Errorf(
			"payload limit exceeded; please create a new mirror for the added tables"))
	}
	return nil
}

// checkSourceTableConfig validates one table's columns.
// If maybeStructuredIngestionConfig is non-nil, column types are validated too.
func checkSourceTableConfig(
	peer *protos.Peer,
	tableIdentifier string,
	maybeStructuredIngestionConfig *protos.StructuredIngestionTableConfig,
	columns []*protos.ColumnSetting,
) APIError {
	if maybeStructuredIngestionConfig != nil && !structured.SupportedSourcePeer(peer) {
		return NewInvalidArgumentApiError(
			fmt.Errorf("table %s declares structured ingestion settings but source peer %s does not support structured ingestion",
				tableIdentifier, peer.Name))
	}
	structuredIngestion := maybeStructuredIngestionConfig.GetEnabled()

	if structuredIngestion {
		if err := structured.ValidateColumns(tableIdentifier, columns); err != nil {
			return NewInvalidArgumentApiError(err)
		}
		return nil
	}
	for _, col := range columns {
		if col.DestinationType == "" {
			continue
		}
		if err := chvalidate.ValidateColumnType(col.DestinationType); err != nil {
			return NewInvalidArgumentApiError(fmt.Errorf("table %s: column %s: %w", tableIdentifier, col.SourceName, err))
		}
	}
	return nil
}

// checkSourcePeerReuse rejects a CDC mirror whose MySQL source peer pins a fixed server_id while
// that peer already backs another streaming CDC mirror. A fixed server_id can only be used by one
// concurrent binlog connection, so sharing such a peer across mirrors makes their replicas collide
// on the source. Peers without a fixed server_id fall back to a random per-connection id and are
// safe to reuse.
func (h *FlowRequestHandler) checkSourcePeerReuse(
	ctx context.Context, cfg *protos.FlowConnectionConfigsCore,
) APIError {
	// A pinned server_id only matters for CDC; a snapshot-only mirror never opens a binlog connection.
	if cfg.DoInitialSnapshot && cfg.InitialSnapshotOnly {
		return nil
	}

	peer, err := connectors.LoadPeer(ctx, h.pool, cfg.SourceName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to load source peer %s: %w", cfg.SourceName, err))
	}
	mysqlCfg := peer.GetMysqlConfig()
	if mysqlCfg == nil || mysqlCfg.ServerId == nil {
		return nil
	}

	// CDC flows for this source peer other than the mirror being validated.
	// query_string IS NULL filters out QRep flows, which do
	// not stream the binlog.
	query := `
	SELECT f.name name, f.config_proto config_proto
	FROM flows f
	JOIN peers p ON f.source_peer = p.id AND p.name = $1
	WHERE f.name != $2 AND f.config_proto IS NOT NULL AND f.query_string IS NULL
	`

	rows, err := h.pool.Query(ctx, query, cfg.SourceName, cfg.FlowJobName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to check source peer reuse for %s: %w", cfg.SourceName, err))
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		var configBytes []byte
		if err := rows.Scan(&name, &configBytes); err != nil {
			return NewInternalApiError(fmt.Errorf("failed to read flow row while checking peer reuse: %w", err))
		}
		var existing protos.FlowConnectionConfigsCore
		if err := proto.Unmarshal(configBytes, &existing); err != nil {
			return NewInternalApiError(fmt.Errorf("failed to unmarshal config for flow %s: %w", name, err))
		}
		// A snapshot-only mirror never streams the binlog, so it cannot collide on server_id.
		if existing.DoInitialSnapshot && existing.InitialSnapshotOnly {
			continue
		}
		return NewFailedPreconditionApiError(
			fmt.Errorf("source peer %q pins server_id=%d, which cannot be shared across mirrors; "+
				"it is already used by CDC mirror %q. Use a distinct source peer (or one without a fixed server_id) for this mirror",
				cfg.SourceName, mysqlCfg.GetServerId(), name),
			NewMirrorErrorInfo(map[string]string{
				common.ErrorMetadataOffendingField: "source_name",
			}))
	}
	if err := rows.Err(); err != nil {
		return NewInternalApiError(fmt.Errorf("failed to iterate flows while checking peer reuse for %s: %w", cfg.SourceName, err))
	}

	return nil
}

func (h *FlowRequestHandler) checkIfMirrorNameExists(ctx context.Context, mirrorName string) (bool, error) {
	var nameExists bool
	if err := h.pool.QueryRow(ctx, "SELECT EXISTS(SELECT * FROM flows WHERE name = $1)", mirrorName).Scan(&nameExists); err != nil {
		return false, fmt.Errorf("failed to check if mirror name exists: %w", err)
	}

	return nameExists, nil
}

// checkFlagsCompatibility blocks resync when a destination feature flag that was
// enabled at mirror creation is now disabled and the stored schema contains
// column types whose type mapping depends on that flag.
func (h *FlowRequestHandler) checkFlagsCompatibility(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
) APIError {
	newFlags, err := h.determineFlags(ctx, cfg.Env, cfg.DestinationName)
	if err != nil {
		return NewInternalApiError(fmt.Errorf("failed to determine destination flags: %w", err))
	}

	schemaHasColumnTypes := func(colTypes []types.QValueKind) (bool, error) {
		tableNames := make([]string, 0, len(cfg.TableMappings))
		for _, tm := range cfg.TableMappings {
			tableNames = append(tableNames, tm.DestinationTableIdentifier)
		}
		schemas, err := internal.LoadTableSchemasFromCatalog(ctx, h.pool, cfg.FlowJobName, tableNames)
		if err != nil {
			return false, err
		}
		for _, schema := range schemas {
			for _, col := range schema.Columns {
				if slices.Contains(colTypes, types.QValueKind(col.Type)) {
					return true, nil
				}
			}
		}
		return false, nil
	}

	for _, flag := range cfg.Flags {
		if slices.Contains(newFlags, flag) {
			continue
		}
		constraint, ok := FlagConstraints[flag]
		if !ok {
			continue
		}
		affected, err := schemaHasColumnTypes(constraint.AffectedTypes)
		if err != nil {
			return NewInternalApiError(fmt.Errorf("failed to check schema for flag %q: %w", flag, err))
		}
		if affected {
			return NewFailedPreconditionApiError(errors.New(constraint.ErrorMessage))
		}
	}
	return nil
}
