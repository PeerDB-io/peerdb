package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// NeedsSetupMetadataTables returns true if the metadata tables need to be set up.
func (c *PostgresConnector) NeedsSetupMetadataTables(ctx context.Context) (bool, error) {
	result, err := c.tableExists(ctx, &common.QualifiedTable{
		Namespace: c.metadataSchema,
		Table:     mirrorJobsTableIdentifier,
	})
	return !result, err
}

// SetupMetadataTables sets up the metadata tables.
func (c *PostgresConnector) SetupMetadataTables(ctx context.Context) error {
	if err := c.createMetadataSchema(ctx); err != nil {
		return err
	}

	if _, err := c.conn.Exec(ctx,
		fmt.Sprintf(createMirrorJobsTableSQL, c.metadataSchema, mirrorJobsTableIdentifier),
	); err != nil && !shared.IsSQLStateError(err, pgerrcode.UniqueViolation, pgerrcode.DuplicateObject) {
		return fmt.Errorf("error creating table %s: %w", mirrorJobsTableIdentifier, err)
	}

	return nil
}

// GetLastOffset returns the last synced offset for a job.
func (c *PostgresConnector) GetLastOffset(ctx context.Context, jobName string) (model.CdcCheckpoint, error) {
	var result model.CdcCheckpoint
	if err := c.conn.QueryRow(
		ctx, fmt.Sprintf(getLastOffsetSQL, c.metadataSchema, mirrorJobsTableIdentifier), jobName,
	).Scan(&result.ID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			c.logger.Info("No row found, returning nil")
			return result, nil
		}
		return result, fmt.Errorf("error while reading result row: %w", err)
	}

	if result.ID == 0 {
		c.logger.Warn("Assuming zero offset means no sync has happened")
	}
	return result, nil
}

// SetLastOffset updates the last synced offset for a job.
func (c *PostgresConnector) SetLastOffset(ctx context.Context, jobName string, lastOffset model.CdcCheckpoint) error {
	if _, err := c.conn.Exec(ctx,
		fmt.Sprintf(setLastOffsetSQL, c.metadataSchema, mirrorJobsTableIdentifier),
		lastOffset.ID, jobName,
	); err != nil {
		return fmt.Errorf("error setting last offset for job %s: %w", jobName, err)
	}

	return nil
}

func (c *PostgresConnector) SyncRecords(ctx context.Context, req *model.SyncRecordsRequest[model.RecordItems]) (*model.SyncResponse, error) {
	return syncRecordsCore(ctx, c, req)
}

func (c *PostgresConnector) SyncPg(ctx context.Context, req *model.SyncRecordsRequest[model.PgItems]) (*model.SyncResponse, error) {
	return syncRecordsCore(ctx, c, req)
}

// ddlApplier stores and applies DDL replicated from a Postgres source (connectors/postgres/ddl).
func (c *PostgresConnector) ddlApplier() *ddl.Applier {
	return ddl.NewApplier(c.conn, c.logger, c.metadataSchema)
}

// syncRecordsCore pushes records to the destination.
func syncRecordsCore[Items model.Items](
	ctx context.Context,
	c *PostgresConnector,
	req *model.SyncRecordsRequest[Items],
) (*model.SyncResponse, error) {
	rawTableIdentifier := getRawTableIdentifier(req.FlowJobName)
	c.logger.Info(fmt.Sprintf("pushing records to Postgres table %s via COPY", rawTableIdentifier))

	numRecords := int64(0)
	tableNameRowsMapping := utils.InitialiseTableRowsMap(req.TableMappings)
	// rows of a record that writes more than one, waiting for the next calls
	var pendingRows [][]any
	// with replicated DDL, raw rows carry the number of DDL statements before them in the batch
	var ddls []ddl.PendingDDL
	streamReadFunc := func() ([]any, error) {
		if len(pendingRows) > 0 {
			row := pendingRows[0]
			pendingRows = pendingRows[1:]
			numRecords += 1
			return row, nil
		}
		for record := range req.Records.GetRecords() {
			var row []any
			switch typedRecord := record.(type) {
			case *model.InsertRecord[Items]:
				itemsJSON, err := typedRecord.Items.ToJSONWithOptions(model.ToJSONOptions{
					UnnestColumns:   nil,
					HStoreAsJSON:    false,
					NilBytesAsEmpty: true,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to serialize insert record items to JSON: %w", err)
				}

				row = []any{
					uuid.New(),
					time.Now().UnixNano(),
					typedRecord.DestinationTableName,
					itemsJSON,
					0,
					"{}",
					req.SyncBatchID,
					"",
				}

			case *model.UpdateRecord[Items]:
				newItemsJSON, err := typedRecord.NewItems.ToJSONWithOptions(model.ToJSONOptions{
					UnnestColumns:   nil,
					HStoreAsJSON:    false,
					NilBytesAsEmpty: true,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to serialize update record new items to JSON: %w", err)
				}
				oldItemsJSON, err := typedRecord.OldItems.ToJSONWithOptions(model.ToJSONOptions{
					UnnestColumns:   nil,
					HStoreAsJSON:    false,
					NilBytesAsEmpty: true,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to serialize update record old items to JSON: %w", err)
				}

				row = []any{
					uuid.New(),
					time.Now().UnixNano(),
					typedRecord.DestinationTableName,
					newItemsJSON,
					1,
					oldItemsJSON,
					req.SyncBatchID,
					utils.KeysToString(typedRecord.UnchangedToastColumns),
				}

			case *model.DeleteRecord[Items]:
				itemsJSON, err := typedRecord.Items.ToJSONWithOptions(model.ToJSONOptions{
					UnnestColumns:   nil,
					HStoreAsJSON:    false,
					NilBytesAsEmpty: true,
				})
				if err != nil {
					return nil, fmt.Errorf("failed to serialize delete record items to JSON: %w", err)
				}

				row = []any{
					uuid.New(),
					time.Now().UnixNano(),
					typedRecord.DestinationTableName,
					itemsJSON,
					2,
					itemsJSON,
					req.SyncBatchID,
					utils.KeysToString(typedRecord.UnchangedToastColumns),
				}

			case *model.MessageRecord[Items]:
				continue

			case *model.TruncateRecord[Items]:
				rows, err := truncateRows(req.Version, req.SyncBatchID, typedRecord)
				if err != nil {
					return nil, err
				}
				if len(rows) == 0 {
					continue
				}
				row, pendingRows = rows[0], append(pendingRows, rows[1:]...)

			case *model.DDLRecord[Items]:
				if !req.ReplicateDDL {
					return nil, fmt.Errorf("DDL record at LSN %d in a mirror that does not replicate DDL", typedRecord.CheckpointID)
				}
				ddls = append(ddls, ddl.PendingDDL{
					Seq:            int32(len(ddls)),
					LSN:            typedRecord.CheckpointID,
					Payload:        typedRecord.Payload,
					MirroredTables: typedRecord.MirroredTables,
				})
				continue

			default:
				return nil, fmt.Errorf("unsupported record type for Postgres flow connector: %T", typedRecord)
			}

			record.PopulateCountMap(tableNameRowsMapping)
			numRecords += 1
			return row, nil
		}

		return nil, nil
	}
	readRow := streamReadFunc
	if req.ReplicateDDL {
		readRow = func() ([]any, error) {
			row, err := streamReadFunc()
			if row != nil {
				row = append(row, int32(len(ddls)))
			}
			return row, err
		}
	}

	syncRecordsTx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("error starting transaction for syncing records: %w", err)
	}
	defer shared.RollbackTx(syncRecordsTx, c.logger)

	copyColumns := []string{
		"_peerdb_uid", "_peerdb_timestamp", "_peerdb_destination_table_name", "_peerdb_data",
		"_peerdb_record_type", "_peerdb_match_data", "_peerdb_batch_id", "_peerdb_unchanged_toast_columns",
	}
	if req.ReplicateDDL {
		copyColumns = append(copyColumns, ddl.SeqColumn)
	}
	syncedRecordsCount, err := syncRecordsTx.CopyFrom(ctx, pgx.Identifier{c.metadataSchema, rawTableIdentifier},
		copyColumns, pgx.CopyFromFunc(readRow))
	if err != nil {
		return nil, fmt.Errorf("error syncing records: %w", err)
	}
	if syncedRecordsCount != numRecords {
		return nil, fmt.Errorf("error syncing records: expected %d records to be synced, but %d were synced",
			numRecords, syncedRecordsCount)
	}

	c.logger.Info(fmt.Sprintf("synced %d records to Postgres table %s via COPY",
		syncedRecordsCount, rawTableIdentifier))

	if len(ddls) > 0 {
		if err := c.ddlApplier().StoreBatch(ctx, syncRecordsTx, req.FlowJobName, req.SyncBatchID, ddls); err != nil {
			return nil, err
		}
	}

	if len(req.Records.SchemaDeltas) != 0 {
		if err := c.prepareSyncSchema(ctx, req.FlowJobName, req.Records.SchemaDeltas); err != nil {
			return nil, err
		}
	}

	// Take the metadata row lock only after DDL finishes. Normalize holds table
	// locks before updating this row, so the reverse order can deadlock.
	lastCP := req.Records.GetLastCheckpoint()
	if err := c.updateSyncMetadata(ctx, req.FlowJobName, lastCP, req.SyncBatchID, syncRecordsTx); err != nil {
		return nil, err
	}
	if err := syncRecordsTx.Commit(ctx); err != nil {
		return nil, err
	}
	if len(ddls) > 0 {
		c.logger.Info("synced replicated DDL", slog.Int64("batchID", req.SyncBatchID), slog.Int("statements", len(ddls)))
	}

	return &model.SyncResponse{
		LastSyncedCheckpoint: lastCP,
		NumRecordsSynced:     numRecords,
		CurrentSyncBatchID:   req.SyncBatchID,
		TableNameRowsMapping: tableNameRowsMapping,
		TableSchemaDeltas:    req.Records.SchemaDeltas,
	}, nil
}

// Destination DDL must commit before the catalog schema: once the catalog knows a
// column, source replay may no longer emit its schema delta.
func (c *PostgresConnector) prepareSyncSchema(ctx context.Context, flowName string, deltas []*protos.TableSchemaDelta) error {
	// c.conn has an open transaction containing the raw records. Use a separate
	// connection so DDL can commit before that transaction saves the checkpoint.
	ddlConn, err := NewPostgresConnFromConfig(ctx, c.conn.Config(), c.Config.TlsHost, c.rdsAuth, c.cloudSQLDialer, c.ssh)
	if err != nil {
		return fmt.Errorf("failed to connect for sync schema changes: %w", err)
	}
	defer ddlConn.Close(ctx)
	if err := c.replayTableSchemaDeltas(ctx, ddlConn, deltas); err != nil {
		return fmt.Errorf("failed to sync schema changes: %w", err)
	}
	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	if err != nil {
		return err
	}
	return internal.ApplySchemaDeltasToCatalog(ctx, catalogPool, flowName, deltas)
}

func (c *PostgresConnector) NormalizeRecords(
	ctx context.Context,
	req *model.NormalizeRecordsRequest,
) (model.NormalizeResponse, error) {
	rawTableIdentifier := getRawTableIdentifier(req.FlowJobName)

	jobMetadataExists, err := c.jobMetadataExists(ctx, req.FlowJobName)
	if err != nil {
		return model.NormalizeResponse{}, err
	}
	// no SyncFlow has run, chill until more records are loaded.
	if !jobMetadataExists {
		c.logger.Info("no metadata found for mirror")
		return model.NormalizeResponse{}, nil
	}

	normBatchID, err := c.GetLastNormalizeBatchID(ctx, req.FlowJobName)
	if err != nil {
		return model.NormalizeResponse{}, fmt.Errorf("failed to get batch for the current mirror: %v", err)
	}

	// normalize has caught up with sync, chill until more records are loaded.
	if normBatchID >= req.SyncBatchID {
		c.logger.Info(fmt.Sprintf("no records to normalize: syncBatchID %d, normalizeBatchID %d",
			req.SyncBatchID, normBatchID))
		return model.NormalizeResponse{
			StartBatchID: normBatchID,
			EndBatchID:   req.SyncBatchID,
		}, nil
	}

	pgversion, err := c.MajorVersion(ctx)
	if err != nil {
		return model.NormalizeResponse{}, err
	}

	alwaysIdentityColumns, err := getAlwaysIdentityColumns(ctx, c.conn, slices.Collect(maps.Keys(req.TableNameSchemaMapping)))
	if err != nil {
		return model.NormalizeResponse{}, err
	}

	normalizeStmtGen := normalizeStmtGenerator{
		Logger:             c.logger,
		rawTableName:       rawTableIdentifier,
		tableSchemaMapping: req.TableNameSchemaMapping,
		peerdbCols: &protos.PeerDBColumns{
			SoftDeleteColName: req.SoftDeleteColName,
			SyncedAtColName:   req.SyncedAtColName,
		},
		supportsMerge:         pgversion >= pkg_pg.POSTGRES_15,
		metadataSchema:        c.metadataSchema,
		alwaysIdentityColumns: alwaysIdentityColumns,
	}

	rows := 0
	var notices []error
	if req.ReplicateDDL {
		// one transaction per batch applies the DDL between the rows around it, so it ignores
		// PEERDB_POSTGRES_NORMALIZE_PARALLELISM: a table committed on its own would see the DDL out of order
		res, err := c.normalizeRecordsWithDDL(ctx, req, normBatchID, &normalizeStmtGen)
		if err != nil {
			return model.NormalizeResponse{}, err
		}
		rows, notices = res.Rows, res.Notices
	} else {
		parallelism, err := internal.PeerDBPostgresNormalizeParallelism(ctx, req.Env)
		if err != nil {
			return model.NormalizeResponse{}, err
		}
		if parallelism < 1 {
			return model.NormalizeResponse{}, fmt.Errorf("PEERDB_POSTGRES_NORMALIZE_PARALLELISM must be at least 1, got %d", parallelism)
		}
		// c.conn applies tables too, so it counts toward the parallelism
		workers := make([]*pgx.Conn, 0, max(min(parallelism, len(req.TableNameSchemaMapping))-1, 0))
		defer func() {
			for _, conn := range workers {
				conn.Close(ctx)
			}
		}()
		for range cap(workers) {
			conn, err := NewPostgresConnFromConfig(ctx, c.conn.Config(), c.Config.TlsHost, c.rdsAuth, c.cloudSQLDialer, c.ssh)
			if err != nil {
				return model.NormalizeResponse{}, fmt.Errorf("failed to connect for concurrent normalize: %w", err)
			}
			workers = append(workers, conn)
			// a worker idles while a batch has no table for it
			setIdleSessionTimeout(ctx, conn, c.logger)
		}

		for batchID := normBatchID + 1; batchID <= req.SyncBatchID; batchID++ {
			unchangedToastColumnsMap, err := c.getTableNametoUnchangedCols(ctx, req.FlowJobName, batchID)
			if err != nil {
				return model.NormalizeResponse{}, err
			}
			normalizeStmtGen.unchangedToastColumnsMap = unchangedToastColumnsMap

			rowsAffected, err := c.normalizeBatch(ctx, batchID, req, &normalizeStmtGen, workers)
			if err != nil {
				return model.NormalizeResponse{}, err
			}
			rows += rowsAffected
			c.logger.Info("normalize: committed batch to destination",
				slog.Int64("batchID", batchID),
				slog.Int64("syncBatchID", req.SyncBatchID),
				slog.Int("rowsAffected", rowsAffected),
			)
		}
	}
	c.logger.Info("normalized records", slog.Int("rows", rows))

	c.cleanupOldRawBatches(ctx, req.Env, rawTableIdentifier, req.SyncBatchID)

	return model.NormalizeResponse{
		StartBatchID: normBatchID + 1,
		EndBatchID:   req.SyncBatchID,
		DDLNotices:   notices,
	}, nil
}

func (c *PostgresConnector) cleanupOldRawBatches(
	ctx context.Context,
	env map[string]string,
	rawTableIdentifier string,
	normalizeBatchID int64,
) {
	threshold, err := internal.PeerDBPostgresRawBatchCleanupThreshold(ctx, env)
	if err != nil {
		c.logger.Warn("failed to read raw batch cleanup threshold setting", slog.Any("error", err))
		return
	}
	if threshold <= 0 {
		return
	}

	cutoffBatchID := normalizeBatchID - threshold
	if cutoffBatchID <= 0 {
		return
	}

	result, err := c.conn.Exec(ctx,
		fmt.Sprintf("DELETE FROM %s.%s WHERE _peerdb_batch_id < $1", c.metadataSchema, rawTableIdentifier),
		cutoffBatchID,
	)
	if err != nil {
		c.logger.Warn("failed to clean up old raw table batches",
			slog.Any("error", err),
			slog.Int64("cutoffBatchID", cutoffBatchID),
		)
		return
	}
	c.logger.Info("cleaned up old raw table batches",
		slog.Int64("cutoffBatchID", cutoffBatchID),
		slog.Int64("rowsDeleted", result.RowsAffected()),
	)
}

// getAlwaysIdentityColumns returns, per destination table, the GENERATED ALWAYS AS IDENTITY columns
// (e.g. recreated by pg_dump from the source), which normalize must insert with OVERRIDING SYSTEM VALUE
// and must not update.
func getAlwaysIdentityColumns(
	ctx context.Context, conn interface {
		Query(context.Context, string, ...any) (pgx.Rows, error)
	}, tables []string,
) (map[string][]string, error) {
	quotedTables := make([]string, 0, len(tables))
	for _, table := range tables {
		parsed, err := common.ParseTableIdentifier(table)
		if err != nil {
			return nil, err
		}
		quotedTables = append(quotedTables, parsed.String())
	}

	rows, err := conn.Query(ctx, `SELECT t.idx, a.attname
		FROM unnest($1::text[]) WITH ORDINALITY AS t(name, idx)
		JOIN pg_attribute a ON a.attrelid = to_regclass(t.name)
		WHERE a.attnum > 0 AND NOT a.attisdropped AND a.attidentity = 'a'`, quotedTables)
	if err != nil {
		return nil, fmt.Errorf("failed to get identity columns of destination tables: %w", err)
	}
	result := make(map[string][]string)
	var idx int64
	var column string
	if _, err := pgx.ForEachRow(rows, []any{&idx, &column}, func() error {
		table := tables[idx-1]
		result[table] = append(result[table], column)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to scan identity columns of destination tables: %w", err)
	}
	return result, nil
}

// CreateRawTable creates a raw table, implementing the Connector interface.
func (c *PostgresConnector) CreateRawTable(ctx context.Context, req *protos.CreateRawTableInput) (*protos.CreateRawTableOutput, error) {
	rawTableIdentifier := getRawTableIdentifier(req.FlowJobName)

	err := c.createMetadataSchema(ctx)
	if err != nil {
		return nil, fmt.Errorf("error creating internal schema: %w", err)
	}

	createRawTableTx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("error starting transaction for creating raw table: %w", err)
	}
	defer shared.RollbackTx(createRawTableTx, c.logger)

	if _, err := createRawTableTx.Exec(ctx, fmt.Sprintf(createRawTableSQL, c.metadataSchema, rawTableIdentifier)); err != nil {
		return nil, fmt.Errorf("error creating raw table: %w", err)
	}
	if _, err := createRawTableTx.Exec(ctx,
		fmt.Sprintf(createRawTableBatchIDIndexSQL, rawTableIdentifier, c.metadataSchema, rawTableIdentifier),
	); err != nil {
		return nil, fmt.Errorf("error creating batch ID index on raw table: %w", err)
	}
	if _, err := createRawTableTx.Exec(ctx,
		fmt.Sprintf(createRawTableDstTableIndexSQL, rawTableIdentifier, c.metadataSchema, rawTableIdentifier),
	); err != nil {
		return nil, fmt.Errorf("error creating destination table index on raw table: %w", err)
	}

	if req.ReplicateDdl {
		if err := c.ddlApplier().EnsureTables(ctx, createRawTableTx, rawTableIdentifier); err != nil {
			return nil, err
		}
	}

	if err := createRawTableTx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("error committing transaction for creating raw table: %w", err)
	}

	return nil, nil
}

func (c *PostgresConnector) StartSetupNormalizedTables(ctx context.Context) (any, error) {
	// Postgres is cool and supports transactional DDL. So we use a transaction.
	return c.conn.Begin(ctx)
}

func (c *PostgresConnector) CleanupSetupNormalizedTables(ctx context.Context, tx any) {
	shared.RollbackTx(tx.(pgx.Tx), c.logger)
}

func (c *PostgresConnector) FinishSetupNormalizedTables(ctx context.Context, tx any) error {
	return tx.(pgx.Tx).Commit(ctx)
}

func (c *PostgresConnector) SetupNormalizedTable(
	ctx context.Context,
	tx any,
	config *protos.SetupNormalizedTableBatchInput,
	tableIdentifier string,
	tableSchema *protos.TableSchema,
	_ protos.DBType,
) (bool, error) {
	createNormalizedTablesTx := tx.(pgx.Tx)

	parsedNormalizedTable, err := common.ParseTableIdentifier(tableIdentifier)
	if err != nil {
		return false, fmt.Errorf("error while parsing table schema and name: %w", err)
	}
	tableAlreadyExists, err := c.tableExists(ctx, parsedNormalizedTable)
	if err != nil {
		return false, fmt.Errorf("error occurred while checking if normalized table exists: %w", err)
	}
	if tableAlreadyExists {
		c.logger.Info("[postgres] table already exists, skipping",
			slog.String("table", tableIdentifier))
		if !config.IsResync {
			return true, nil
		}

		err := c.ExecuteCommand(ctx, fmt.Sprintf(dropTableIfExistsSQL,
			common.QuoteIdentifier(parsedNormalizedTable.Namespace),
			common.QuoteIdentifier(parsedNormalizedTable.Table)))
		if err != nil {
			return false, fmt.Errorf("error while dropping _resync table: %w", err)
		}
		c.logger.Info("[postgres] dropped resync table for resync", slog.String("resyncTable", parsedNormalizedTable.String()))
	}

	// convert the column names and types to Postgres types
	normalizedTableCreateSQL := generateCreateTableSQLForNormalizedTable(config, parsedNormalizedTable, tableSchema)
	_, err = c.execWithLoggingTx(ctx, normalizedTableCreateSQL, createNormalizedTablesTx)
	if err != nil {
		return false, fmt.Errorf("error while creating normalized table: %w", err)
	}

	return false, nil
}

func (c *PostgresConnector) ReplayTableSchemaDeltas(
	ctx context.Context,
	_ map[string]string,
	flowJobName string,
	_ []*protos.TableMapping,
	schemaDeltas []*protos.TableSchemaDelta,
	_ []string,
	_ uint32, _ protos.DBType,
) error {
	return c.replayTableSchemaDeltas(ctx, c.conn, schemaDeltas)
}

func (c *PostgresConnector) replayTableSchemaDeltas(ctx context.Context, conn *pgx.Conn, schemaDeltas []*protos.TableSchemaDelta) error {
	if len(schemaDeltas) == 0 {
		return nil
	}

	// Postgres is cool and supports transactional DDL. So we use a transaction.
	tableSchemaModifyTx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("error starting transaction for schema modification: %w",
			err)
	}
	defer shared.RollbackTx(tableSchemaModifyTx, c.logger)

	for _, schemaDelta := range schemaDeltas {
		if schemaDelta == nil || len(schemaDelta.AddedColumns) == 0 {
			continue
		}

		for _, addedColumn := range schemaDelta.AddedColumns {
			columnType := addedColumn.Type
			switch schemaDelta.System {
			case protos.TypeSystem_Q:
				columnType = qValueKindToPostgresType(columnType)
			case protos.TypeSystem_PG:
				// schema qualification handled after numeric typmod check
			default:
				return fmt.Errorf("unknown type system %d", schemaDelta.System)
			}

			if strings.EqualFold(columnType, "numeric") && addedColumn.TypeModifier != -1 {
				precision, scale := common.ParseNumericTypmod(addedColumn.TypeModifier)
				columnType = fmt.Sprintf("numeric(%d,%d)", precision, scale)
			} else if schemaDelta.System == protos.TypeSystem_PG && addedColumn.TypeSchemaName != "" {
				schemaQualifiedType := common.QualifiedTable{
					Namespace: addedColumn.TypeSchemaName,
					Table:     columnType,
				}
				columnType = schemaQualifiedType.String()
			}

			dstSchemaTable, err := common.ParseTableIdentifier(schemaDelta.DstTableName)
			if err != nil {
				return fmt.Errorf("error parsing schema and table for %s: %w", schemaDelta.DstTableName, err)
			}

			_, err = c.execWithLoggingTx(ctx, fmt.Sprintf(
				"ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS %s %s",
				common.QuoteIdentifier(dstSchemaTable.Namespace),
				common.QuoteIdentifier(dstSchemaTable.Table),
				common.QuoteIdentifier(addedColumn.Name), columnType), tableSchemaModifyTx)
			if err != nil {
				return fmt.Errorf("failed to add column %s for table %s: %w", addedColumn.Name,
					schemaDelta.DstTableName, err)
			}
			c.logger.Info(fmt.Sprintf("[schema delta replay] added column %s with data type %s",
				addedColumn.Name, addedColumn.Type),
				slog.String("srcTableName", schemaDelta.SrcTableName),
				slog.String("dstTableName", schemaDelta.DstTableName),
			)
		}
	}

	if err := tableSchemaModifyTx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction for table schema modification: %w", err)
	}
	return nil
}

func (c *PostgresConnector) SyncFlowCleanup(ctx context.Context, jobName string) error {
	syncFlowCleanupTx, err := c.conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("unable to begin transaction for sync flow cleanup: %w", err)
	}
	defer shared.RollbackTx(syncFlowCleanupTx, c.logger)

	if _, err := c.execWithLoggingTx(ctx,
		fmt.Sprintf(dropTableIfExistsSQL, c.metadataSchema, getRawTableIdentifier(jobName)), syncFlowCleanupTx,
	); err != nil {
		return fmt.Errorf("unable to drop raw table: %w", err)
	}
	if err := c.ddlApplier().DropMirror(ctx, syncFlowCleanupTx, jobName); err != nil {
		return err
	}

	mirrorJobsTableExists, err := c.tableExists(ctx, &common.QualifiedTable{
		Namespace: c.metadataSchema,
		Table:     mirrorJobsTableIdentifier,
	})
	if err != nil {
		return fmt.Errorf("unable to check if job metadata table exists: %w", err)
	}
	if mirrorJobsTableExists {
		if _, err := syncFlowCleanupTx.Exec(ctx,
			fmt.Sprintf(deleteJobMetadataSQL, c.metadataSchema, mirrorJobsTableIdentifier), jobName,
		); err != nil {
			return fmt.Errorf("unable to delete job metadata: %w", err)
		}
	}

	if err := syncFlowCleanupTx.Commit(ctx); err != nil {
		return fmt.Errorf("unable to commit transaction for sync flow cleanup: %w", err)
	}

	return nil
}

func (c *PostgresConnector) RenameTables(
	ctx context.Context,
	req *protos.RenameTablesInput,
	tableNameSchemaMapping map[string]*protos.TableSchema,
) (*protos.RenameTablesOutput, error) {
	// transfer soft-deleted rows and build the original tables' indexes on the _resync tables
	// before taking locks for the swap
	resyncIndexes := make(map[string][]resyncIndex, len(req.RenameTableOptions))
	for _, renameRequest := range req.RenameTableOptions {
		if renameRequest.CurrentName == renameRequest.NewName {
			continue
		}
		srcTable, err := common.ParseTableIdentifier(renameRequest.CurrentName)
		if err != nil {
			return nil, fmt.Errorf("unable to parse source %s: %w", renameRequest.CurrentName, err)
		}
		dstTable, err := common.ParseTableIdentifier(renameRequest.NewName)
		if err != nil {
			return nil, fmt.Errorf("unable to parse destination %s: %w", renameRequest.NewName, err)
		}
		if exists, err := c.tableExists(ctx, srcTable); err != nil {
			return nil, fmt.Errorf("unable to check if _resync table exists: %w", err)
		} else if !exists {
			continue
		}
		if exists, err := c.tableExists(ctx, dstTable); err != nil {
			return nil, fmt.Errorf("unable to check if original table exists: %w", err)
		} else if !exists {
			c.logger.Info(fmt.Sprintf("table '%s' did not exist, skipped soft delete transfer", dstTable))
			continue
		}

		// Carry over rows deleted at the source since the original table was synced, before the
		// indexes are built: a unique index that the transferred rows conflict with is then skipped
		// like any other index that cannot be carried over, instead of failing the swap.
		// This commits before the swap, so it must not run twice on activity retries. The pkey
		// comparison does not guarantee that (with replica identity full every column is compared,
		// and NULLs never match), but the snapshot never writes soft-deleted rows, so any such row
		// in the _resync table means a previous attempt already transferred them in one statement.
		var softDeletesTransferred bool
		if req.SoftDeleteColName != "" {
			if err := c.conn.QueryRow(ctx, fmt.Sprintf("SELECT EXISTS(SELECT 1 FROM %s WHERE %s)",
				srcTable.String(), common.QuoteIdentifier(req.SoftDeleteColName)),
			).Scan(&softDeletesTransferred); err != nil {
				return nil, fmt.Errorf("unable to check soft-deletes of %s: %w", srcTable, err)
			}
		}
		if req.SoftDeleteColName != "" && !softDeletesTransferred {
			tableSchema := tableNameSchemaMapping[renameRequest.CurrentName]
			columnNames := make([]string, 0, len(tableSchema.Columns))
			for _, col := range tableSchema.Columns {
				columnNames = append(columnNames, common.QuoteIdentifier(col.Name))
			}

			var pkeyColCompare strings.Builder
			for _, col := range tableSchema.PrimaryKeyColumns {
				pkeyColCompare.WriteString("original_table.")
				pkeyColCompare.WriteString(common.QuoteIdentifier(col))
				pkeyColCompare.WriteString(" = resync_table.")
				pkeyColCompare.WriteString(common.QuoteIdentifier(col))
				pkeyColCompare.WriteString(" AND ")
			}
			pkeyColCompareStr := strings.TrimSuffix(pkeyColCompare.String(), " AND ")

			allCols := strings.Join(columnNames, ",")
			src, dst := srcTable.String(), dstTable.String()
			c.logger.Info(fmt.Sprintf("handling soft-deletes for table '%s'...", dst))
			if _, err := c.execWithLogging(ctx,
				fmt.Sprintf(
					"INSERT INTO %s(%s) SELECT %s,true AS %s FROM %s original_table "+
						"WHERE NOT EXISTS (SELECT 1 FROM %s resync_table WHERE %s)",
					src, fmt.Sprintf("%s,%s", allCols, common.QuoteIdentifier(req.SoftDeleteColName)), allCols, req.SoftDeleteColName,
					dst, src, pkeyColCompareStr)); err != nil {
				return nil, fmt.Errorf("unable to handle soft-deletes for table %s: %w", dst, err)
			}
		}

		indexes, err := c.buildResyncIndexes(ctx, srcTable, dstTable)
		if err != nil {
			return nil, fmt.Errorf("unable to build indexes of %s on %s: %w", dstTable, srcTable, err)
		}
		resyncIndexes[renameRequest.CurrentName] = indexes
	}

	renameTablesTx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to begin transaction for rename tables: %w", err)
	}
	defer shared.RollbackTx(renameTablesTx, c.logger)

	for _, renameRequest := range req.RenameTableOptions {
		srcTable, err := common.ParseTableIdentifier(renameRequest.CurrentName)
		if err != nil {
			return nil, fmt.Errorf("unable to parse source %s: %w", renameRequest.CurrentName, err)
		}
		src := srcTable.String()

		resyncTableExists, err := c.checkIfTableExistsWithTx(ctx, srcTable.Namespace, srcTable.Table, renameTablesTx)
		if err != nil {
			return nil, fmt.Errorf("unable to check if _resync table exists: %w", err)
		}

		if !resyncTableExists {
			c.logger.Info(fmt.Sprintf("table '%s' does not exist, skipping rename", src))
			continue
		}

		dstTable, err := common.ParseTableIdentifier(renameRequest.NewName)
		if err != nil {
			return nil, fmt.Errorf("unable to parse destination %s: %w", renameRequest.NewName, err)
		}
		dst := dstTable.String()

		// renaming and dropping such that the _resync table is the new destination
		c.logger.Info(fmt.Sprintf("renaming table '%s' to '%s'...", src, dst))

		// drop the dst table if exists
		if _, err := c.execWithLoggingTx(ctx, "DROP TABLE IF EXISTS "+dst, renameTablesTx); err != nil {
			return nil, fmt.Errorf("unable to drop table %s: %w", dst, err)
		}

		// rename the src table to dst
		if _, err := c.execWithLoggingTx(ctx,
			fmt.Sprintf("ALTER TABLE %s RENAME TO %s", src, common.QuoteIdentifier(dstTable.Table)),
			renameTablesTx,
		); err != nil {
			return nil, fmt.Errorf("unable to rename table %s to %s: %w", src, dst, err)
		}

		if err := c.restoreResyncIndexes(ctx, renameTablesTx, dstTable, resyncIndexes[renameRequest.CurrentName]); err != nil {
			return nil, fmt.Errorf("unable to restore indexes of %s: %w", dst, err)
		}

		c.logger.Info(fmt.Sprintf("successfully renamed table '%s' to '%s'", src, dst))
	}

	if err := renameTablesTx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("unable to commit transaction for rename tables: %w", err)
	}

	return &protos.RenameTablesOutput{
		FlowJobName: req.FlowJobName,
	}, nil
}

func (c *PostgresConnector) RemoveTableEntriesFromRawTable(
	ctx context.Context,
	req *protos.RemoveTablesFromRawTableInput,
) error {
	rawTableIdentifier := getRawTableIdentifier(req.FlowJobName)
	for _, tableName := range req.DestinationTableNames {
		_, err := c.execWithLogging(ctx, fmt.Sprintf("DELETE FROM %s WHERE _peerdb_destination_table_name = %s"+
			" AND _peerdb_batch_id > %d AND _peerdb_batch_id <= %d",
			common.QuoteIdentifier(rawTableIdentifier), utils.QuoteLiteral(tableName), req.NormalizeBatchId, req.SyncBatchId))
		if err != nil {
			c.logger.Error("failed to remove entries from raw table", slog.Any("error", err))
		}

		c.logger.Info(fmt.Sprintf("successfully removed entries for table '%s' from raw table", tableName))
	}

	return nil
}
