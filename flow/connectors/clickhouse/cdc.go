package connclickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	chinternal "github.com/PeerDB-io/peerdb/flow/internal/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/model/qvalue"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

const (
	checkIfTableExistsSQL = `SELECT exists(SELECT 1 FROM system.tables WHERE database = %s AND name = %s) AS table_exists`
	dropTableIfExistsSQL  = "DROP TABLE IF EXISTS %s%s"
	rawColumns            = `(
		_peerdb_uid UUID,
		_peerdb_timestamp Int64,
		_peerdb_destination_table_name String,
		_peerdb_data String,
		_peerdb_record_type Int,
		_peerdb_match_data String,
		_peerdb_batch_id Int64,
		_peerdb_unchanged_toast_columns String
	)`
	zooPathPrefix = "/clickhouse/tables/{uuid}/{shard}/{database}/"
)

var rawTableDeletePollIntervals = []time.Duration{5 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute}

// GetRawTableName returns the raw table name for the given table identifier.
func (c *ClickHouseConnector) GetRawTableName(flowJobName string) string {
	return "_peerdb_raw_" + shared.ReplaceIllegalCharactersWithUnderscores(flowJobName)
}

func (c *ClickHouseConnector) checkIfTableExists(ctx context.Context, databaseName string, tableIdentifier string) (bool, error) {
	var result uint8
	if err := c.queryRow(ctx,
		fmt.Sprintf(checkIfTableExistsSQL, peerdb_clickhouse.QuoteLiteral(databaseName), peerdb_clickhouse.QuoteLiteral(tableIdentifier)),
	).Scan(&result); err != nil {
		return false, fmt.Errorf("error while reading result row: %w", err)
	}

	return result == 1, nil
}

func (c *ClickHouseConnector) CreateRawTable(ctx context.Context, req *protos.CreateRawTableInput) (*protos.CreateRawTableOutput, error) {
	var rawDistributedName string
	rawTableName := c.GetRawTableName(req.FlowJobName)
	engine := "MergeTree()"
	if c.Config.Replicated {
		engine = fmt.Sprintf(
			"ReplicatedMergeTree('%s%s','{replica}')",
			zooPathPrefix,
			peerdb_clickhouse.EscapeStr(rawTableName),
		)
	}
	onCluster := c.onCluster()
	if onCluster != "" {
		rawDistributedName = rawTableName
		rawTableName += "_shard"
	}

	ttlDays, err := internal.PeerDBClickHouseRawTableTTLDays(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to load raw table TTL days: %w", err)
	}
	createRawTableSQL := `CREATE TABLE IF NOT EXISTS %s%s %s ENGINE = %s ORDER BY (_peerdb_batch_id, _peerdb_destination_table_name)` +
		` TTL toDateTime(fromUnixTimestamp64Nano(_peerdb_timestamp)) + INTERVAL ` + strconv.FormatUint(uint64(ttlDays), 10) + ` DAY` +
		` SETTINGS ttl_only_drop_parts = 1`
	if err := c.execWithLogging(ctx,
		fmt.Sprintf(createRawTableSQL, peerdb_clickhouse.QuoteIdentifier(rawTableName), onCluster, rawColumns, engine),
	); err != nil {
		return nil, fmt.Errorf("unable to create raw table: %w", err)
	}

	if onCluster != "" {
		createRawDistributedSQL := `CREATE TABLE IF NOT EXISTS %s%s %s ENGINE = Distributed(%s,%s,%s,cityHash64(_peerdb_uid))`
		if err := c.execWithLogging(ctx,
			fmt.Sprintf(createRawDistributedSQL, peerdb_clickhouse.QuoteIdentifier(rawDistributedName), onCluster,
				rawColumns,
				peerdb_clickhouse.QuoteIdentifier(c.Config.Cluster),
				peerdb_clickhouse.QuoteIdentifier(c.Config.Database),
				peerdb_clickhouse.QuoteIdentifier(rawTableName)),
		); err != nil {
			return nil, fmt.Errorf("unable to create raw table: %w", err)
		}
	}

	return &protos.CreateRawTableOutput{
		TableIdentifier: rawTableName,
	}, nil
}

func (c *ClickHouseConnector) avroSyncMethod(flowJobName string, env map[string]string, version uint32) *ClickHouseAvroSyncMethod {
	qrepConfig := &protos.QRepConfig{
		StagingPath:                c.staging.BucketPath(),
		FlowJobName:                flowJobName,
		DestinationTableIdentifier: c.GetRawTableName(flowJobName),
		Env:                        env,
		Version:                    version,
	}
	return NewClickHouseAvroSyncMethod(qrepConfig, c)
}

func (c *ClickHouseConnector) syncRecordsViaAvro(
	ctx context.Context,
	req *model.SyncRecordsRequest[model.RecordItems],
	syncBatchID int64,
) (*model.SyncResponse, error) {
	tableNameRowsMapping := utils.InitialiseTableRowsMap(req.TableMappings)
	unboundedNumericAsString, err := internal.PeerDBEnableClickHouseNumericAsString(ctx, req.Env)
	if err != nil {
		return nil, err
	}
	streamReq := model.NewRecordsToStreamRequest(
		req.Records.GetRecords(), tableNameRowsMapping, syncBatchID, unboundedNumericAsString,
		protos.DBType_CLICKHOUSE,
	)
	numericTruncator := model.NewStreamNumericTruncator(req.TableMappings, NumericDestinationTypes)
	stream, err := utils.RecordsToRawTableStream(streamReq, numericTruncator)
	if err != nil {
		return nil, fmt.Errorf("failed to convert records to raw table stream: %w", err)
	}

	avroSyncer := c.avroSyncMethod(req.FlowJobName, req.Env, req.Version)
	numRecords, err := avroSyncer.SyncRecords(ctx, req.Env, stream, req.FlowJobName, syncBatchID)
	if err != nil {
		return nil, err
	}
	warnings := numericTruncator.Warnings()

	if err := c.ReplayTableSchemaDeltas(
		ctx, req.Env, req.FlowJobName, req.TableMappings, req.Records.SchemaDeltas, req.Flags, req.Version, req.SourceType,
	); err != nil {
		return nil, fmt.Errorf("failed to sync schema changes: %w", err)
	}

	return &model.SyncResponse{
		LastSyncedCheckpoint: req.Records.GetLastCheckpoint(),
		NumRecordsSynced:     numRecords,
		CurrentSyncBatchID:   syncBatchID,
		TableNameRowsMapping: tableNameRowsMapping,
		TableSchemaDeltas:    req.Records.SchemaDeltas,
		Warnings:             warnings,
	}, nil
}

func (c *ClickHouseConnector) SyncRecords(ctx context.Context, req *model.SyncRecordsRequest[model.RecordItems]) (*model.SyncResponse, error) {
	res, err := c.syncRecordsViaAvro(ctx, req, req.SyncBatchID)
	if err != nil {
		return nil, err
	}

	if err := c.FinishBatch(ctx, req.FlowJobName, req.SyncBatchID, res.LastSyncedCheckpoint, res.TableSchemaDeltas); err != nil {
		c.logger.Error("failed to increment id", slog.Any("error", err))
		return nil, err
	}

	return res, nil
}

// getDistributedShardTable queries the Distributed table engine definition from system.tables
// and extracts the shard (local) table name. After a resync, shard tables have a timestamp suffix
// (e.g., table_shard1710425678) and the Distributed table is the source of truth for the actual name.
func (c *ClickHouseConnector) getDistributedShardTable(ctx context.Context, tableName string) (string, error) {
	var engineFull string
	if err := c.queryRow(ctx, fmt.Sprintf(
		"SELECT engine_full FROM system.tables WHERE database = %s AND name = %s AND engine = 'Distributed'",
		peerdb_clickhouse.QuoteLiteral(c.Config.Database),
		peerdb_clickhouse.QuoteLiteral(tableName),
	)).Scan(&engineFull); err != nil {
		return "", fmt.Errorf("failed to get engine_full for Distributed table %s: %w", tableName, err)
	}

	// engine_full format: Distributed('cluster', 'database', 'shard_table'[, sharding_key[, 'policy']])
	// Extract the third single-quoted parameter (the shard table name).
	quoted := extractSingleQuotedStrings(engineFull)
	if len(quoted) < 3 {
		return "", fmt.Errorf("unexpected engine_full format for Distributed table %s: %s", tableName, engineFull)
	}
	return quoted[2], nil
}

// extractSingleQuotedStrings returns all single-quoted string values from s in order.
func extractSingleQuotedStrings(s string) []string {
	var result []string
	for {
		start := strings.IndexByte(s, '\'')
		if start == -1 {
			break
		}
		// Scan for the closing quote, skipping backslash-escaped characters.
		var val strings.Builder
		i := start + 1
		found := false
		for i < len(s) {
			if s[i] == '\\' && i+1 < len(s) {
				val.WriteByte(s[i+1])
				i += 2
			} else if s[i] == '\'' {
				found = true
				i++
				break
			} else {
				val.WriteByte(s[i])
				i++
			}
		}
		if !found {
			break
		}
		result = append(result, val.String())
		s = s[i:]
	}
	return result
}

// destinationDefaultExpr is the source default a destination column carries, shared by ADD COLUMN and
// normalize so rows synced before the column existed get the same value either way.
func destinationDefaultExpr(column *protos.FieldDescription, flags []string) *string {
	qvKind := types.QValueKind(column.Type)
	if (qvKind == types.QValueKindTime || qvKind == types.QValueKindTimeTZ) &&
		!slices.Contains(flags, shared.Flag_ClickHouseTime64Enabled) {
		// on the legacy path time lands in DateTime64 as an offset from the epoch,
		// which the source's 'HH:MM:SS' literal does not describe
		return nil
	}
	return column.DefaultExpr
}

func (c *ClickHouseConnector) ReplayTableSchemaDeltas(
	ctx context.Context,
	env map[string]string,
	flowJobName string,
	tableMappings []*protos.TableMapping,
	schemaDeltas []*protos.TableSchemaDelta,
	flags []string,
	version uint32,
	sourceType protos.DBType,
) error {
	if len(schemaDeltas) == 0 {
		return nil
	}

	onCluster := c.onCluster()
	for _, schemaDelta := range schemaDeltas {
		if schemaDelta == nil || len(schemaDelta.AddedColumns) == 0 {
			continue
		}

		var tm *protos.TableMapping
		for _, tableMapping := range tableMappings {
			if tableMapping.SourceTableIdentifier == schemaDelta.SrcTableName &&
				tableMapping.DestinationTableIdentifier == schemaDelta.DstTableName {
				tm = tableMapping
				break
			}
		}

		// Resolve the actual shard table name from the Distributed table definition.
		// After resync, the shard table has a timestamp suffix (e.g., table_shard1710425678)
		// and hardcoding "_shard" would target the wrong table.
		// Distributed table isn't created for null tables
		var shardTableName string
		if c.Config.Cluster != "" && (tm == nil || tm.Engine != protos.TableEngine_CH_ENGINE_NULL) {
			var err error
			shardTableName, err = c.getDistributedShardTable(ctx, schemaDelta.DstTableName)
			if err != nil {
				return fmt.Errorf("failed to resolve shard table for %s: %w", schemaDelta.DstTableName, err)
			}
		}

		for _, addedColumn := range schemaDelta.AddedColumns {
			qvKind := types.QValueKind(addedColumn.Type)
			clickHouseColType, err := qvalue.ToDWHColumnType(
				ctx, qvKind, env, protos.DBType_CLICKHOUSE, c.chVersion, addedColumn, schemaDelta.NullableEnabled, flags, version, sourceType,
			)
			if err != nil {
				return fmt.Errorf("failed to convert column type %s to ClickHouse type: %w", addedColumn.Type, err)
			}

			defaultExpr := destinationDefaultExpr(addedColumn, flags)
			if defaultExpr == nil && addedColumn.DefaultExpr != nil {
				c.logger.Warn("[schema delta replay] omitting source default for time column without Time64 support",
					slog.String("column", addedColumn.Name), slog.String("default", *addedColumn.DefaultExpr))
			}

			columnDef := clickHouseColType
			if defaultExpr != nil {
				columnDef += " DEFAULT " + *defaultExpr
			}

			addColumn := func(tableName, def string) error {
				return c.execWithLogging(ctx,
					fmt.Sprintf("ALTER TABLE %s%s ADD COLUMN IF NOT EXISTS %s %s",
						peerdb_clickhouse.QuoteIdentifier(tableName), onCluster,
						peerdb_clickhouse.QuoteIdentifier(addedColumn.Name), def))
			}

			// retry without default if ch rejected the expression
			addColumnWithDefaultFallback := func(tableName string) error {
				err := addColumn(tableName, columnDef)
				if err == nil || defaultExpr == nil {
					return err
				}
				c.logger.Warn("[schema delta replay] retrying added column without its source default",
					slog.String("column", addedColumn.Name), slog.String("default", *defaultExpr),
					slog.String("destination table name", tableName), slog.Any("error", err))
				// the catalog schema saved with this batch must not hand normalize a default ClickHouse rejected
				addedColumn.DefaultExpr = nil
				return addColumn(tableName, clickHouseColType)
			}

			if shardTableName != "" {
				if err := addColumnWithDefaultFallback(shardTableName); err != nil {
					return fmt.Errorf("failed to add column %s for table shards %s: %w", addedColumn.Name, schemaDelta.DstTableName, err)
				}
			}

			if err := addColumnWithDefaultFallback(schemaDelta.DstTableName); err != nil {
				return fmt.Errorf("failed to add column %s for table %s: %w", addedColumn.Name, schemaDelta.DstTableName, err)
			}
			c.logger.Info(
				"[schema delta replay] added column",
				slog.String("column", addedColumn.Name), slog.String("type", columnDef),
				slog.String("destination table name", schemaDelta.DstTableName), slog.String("source table name", schemaDelta.SrcTableName),
			)
		}
	}

	return nil
}

func (c *ClickHouseConnector) RenameTables(
	ctx context.Context,
	req *protos.RenameTablesInput,
) (*protos.RenameTablesOutput, error) {
	onCluster := c.onCluster()
	dropTableSQLWithCHSetting := dropTableIfExistsSQL +
		chinternal.NewCHSettingsString(c.chVersion, chinternal.SettingMaxTableSizeToDrop, "0")
	for _, renameRequest := range req.RenameTableOptions {
		if renameRequest.CurrentName == renameRequest.NewName {
			c.logger.Info("table rename is nop, probably Null table engine, skipping rename for it",
				slog.String("table", renameRequest.CurrentName))
			continue
		}

		resyncTableExists, err := c.checkIfTableExists(ctx, c.Config.Database, renameRequest.CurrentName)
		if err != nil {
			return nil, fmt.Errorf("unable to check if resync table %s exists: %w", renameRequest.CurrentName, err)
		}

		if !resyncTableExists {
			c.logger.Info("table does not exist, skipping rename for it", slog.String("table", renameRequest.CurrentName))
			continue
		}

		originalTableExists, err := c.checkIfTableExists(ctx, c.Config.Database, renameRequest.NewName)
		if err != nil {
			return nil, fmt.Errorf("unable to check if table %s exists: %w", renameRequest.NewName, err)
		}

		if originalTableExists {
			// Before swapping, resolve the shard table that the original Distributed table currently points to.
			// After the EXCHANGE the Distributed table is dropped, leaving that shard orphaned unless we drop it explicitly.
			var originalShardTable string
			if c.Config.Cluster != "" {
				originalShardTable, err = c.getDistributedShardTable(ctx, renameRequest.NewName)
				if err != nil {
					c.logger.Warn("could not resolve shard table for original distributed table, old shard may be left behind",
						slog.String("table", renameRequest.NewName), slog.Any("error", err))
					originalShardTable = ""
				}
			}

			// target table exists, so we can attempt to swap. In most cases, we will have Atomic engine,
			// which supports a special query to exchange two tables, allowing dependent (materialized) views and dictionaries on these tables
			c.logger.Info("attempting atomic exchange",
				slog.String("OldName", renameRequest.CurrentName), slog.String("NewName", renameRequest.NewName))
			if err = c.execWithLogging(ctx,
				fmt.Sprintf("EXCHANGE TABLES %s and %s%s", peerdb_clickhouse.QuoteIdentifier(renameRequest.NewName),
					peerdb_clickhouse.QuoteIdentifier(renameRequest.CurrentName), onCluster),
			); err == nil {
				if err := c.execWithLogging(ctx,
					fmt.Sprintf(dropTableSQLWithCHSetting, peerdb_clickhouse.QuoteIdentifier(renameRequest.CurrentName), onCluster),
				); err != nil {
					return nil, fmt.Errorf("unable to drop exchanged table %s: %w", renameRequest.CurrentName, err)
				}
				// Drop the original shard table that is now orphaned after the Distributed table was exchanged and dropped.
				if originalShardTable != "" {
					if err := c.execWithLogging(ctx,
						fmt.Sprintf(dropTableSQLWithCHSetting, peerdb_clickhouse.QuoteIdentifier(originalShardTable), onCluster),
					); err != nil {
						return nil, fmt.Errorf("unable to drop orphaned shard table %s: %w", originalShardTable, err)
					}
					c.logger.Info("dropped orphaned shard table after resync exchange", slog.String("shardTable", originalShardTable))
				}
			} else if ex, ok := errors.AsType[*clickhouse.Exception](err); !ok || chproto.Error(ex.Code) != chproto.ErrNotImplemented {
				// move on to the fallback code if unimplemented, in all other error codes / types return,
				// since we know/assume exchange would be the sensible action
				return nil, fmt.Errorf("unable to exchange tables %s and %s: %w", renameRequest.NewName, renameRequest.CurrentName, err)
			}
		}

		// either original table doesn't exist, in which case it is safe to just run rename,
		// or err is set (in which case err comes from EXCHANGE TABLES)
		if !originalTableExists || err != nil {
			if err := c.execWithLogging(ctx,
				fmt.Sprintf(dropTableSQLWithCHSetting, peerdb_clickhouse.QuoteIdentifier(renameRequest.NewName), onCluster),
			); err != nil {
				return nil, fmt.Errorf("unable to drop table %s: %w", renameRequest.NewName, err)
			}

			if err := c.execWithLogging(ctx, fmt.Sprintf("RENAME TABLE %s TO %s%s",
				peerdb_clickhouse.QuoteIdentifier(renameRequest.CurrentName),
				peerdb_clickhouse.QuoteIdentifier(renameRequest.NewName), onCluster,
			)); err != nil {
				return nil, fmt.Errorf("unable to rename table %s to %s: %w", renameRequest.CurrentName, renameRequest.NewName, err)
			}
		}

		c.logger.Info("successfully renamed table",
			slog.String("OldName", renameRequest.CurrentName), slog.String("NewName", renameRequest.NewName))
	}

	return &protos.RenameTablesOutput{
		FlowJobName: req.FlowJobName,
	}, nil
}

func (c *ClickHouseConnector) SyncFlowCleanup(ctx context.Context, jobName string) error {
	// delete raw table if exists
	rawTableIdentifier := c.GetRawTableName(jobName)
	onCluster := c.onCluster()
	dropTableSQLWithCHSetting := dropTableIfExistsSQL +
		chinternal.NewCHSettingsString(c.chVersion, chinternal.SettingMaxTableSizeToDrop, "0")
	if err := c.execWithLogging(ctx,
		fmt.Sprintf(dropTableSQLWithCHSetting, peerdb_clickhouse.QuoteIdentifier(rawTableIdentifier), onCluster),
	); err != nil {
		return fmt.Errorf("[clickhouse] unable to drop raw table: %w", err)
	}
	if onCluster != "" {
		if err := c.execWithLogging(ctx,
			fmt.Sprintf(dropTableSQLWithCHSetting, peerdb_clickhouse.QuoteIdentifier(rawTableIdentifier+"_shard"), onCluster),
		); err != nil {
			return fmt.Errorf("[clickhouse] unable to drop raw table: %w", err)
		}
	}
	c.logger.Info("successfully dropped raw table", slog.String("table", rawTableIdentifier))

	return nil
}

func (c *ClickHouseConnector) RemoveTableEntriesFromRawTable(
	ctx context.Context,
	req *protos.RemoveTablesFromRawTableInput,
) error {
	if c.Config.Cluster != "" {
		// this operation isn't crucial, okay to skip
		c.logger.Info("skipping raw table cleanup of tables, DELETE not supported on Distributed table engine",
			slog.Any("tables", req.DestinationTableNames))
		return nil
	}

	rawTableName := c.GetRawTableName(req.FlowJobName)

	deleteSettings := chinternal.NewCHSettings(c.chVersion)
	// Return as soon as the mutation is registered
	deleteSettings.Add(chinternal.SettingLightweightDeletesSync, "0")
	// Enforce deletes through mutations regardless of the server settings
	deleteSettings.Add(chinternal.SettingLightweightDeleteMode, "'alter_update'")

	deleteSettingsStr := deleteSettings.String()

	// chunk to bound statement size, one mutation covers many tables instead of one mutation each
	for chunk := range slices.Chunk(req.DestinationTableNames, 100) {
		quoted := make([]string, len(chunk))
		for i, tableName := range chunk {
			quoted[i] = peerdb_clickhouse.QuoteLiteral(tableName)
		}
		condition := fmt.Sprintf("_peerdb_destination_table_name IN (%s) AND _peerdb_batch_id > %d AND _peerdb_batch_id <= %d",
			strings.Join(quoted, ","), req.NormalizeBatchId, req.SyncBatchId)
		// Better to use lightweight deletes here as the main goal is to not have
		// rows in the table be visible by the NormalizeRecords' INSERT INTO SELECT queries
		if err := c.execWithLogging(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s%s", rawTableName, condition, deleteSettingsStr)); err != nil {
			return fmt.Errorf("unable to remove tables from raw table: %w", err)
		}

		// Poll the raw table to ensure all rows matching the condition are removed.
		// This replaces lightweight_deletes_sync=2 at the lightweight delete level and waiting on the query result
		// as the connection might drop on long-running queries.
		//
		// Check https://linear.app/clickhouse/issue/DBI-1405 for more details
		probeQuery := fmt.Sprintf("SELECT 1 FROM %s WHERE %s LIMIT 1", rawTableName, condition)
		pendingRows := true
		for attempt := 0; pendingRows; attempt++ {
			interval := rawTableDeletePollIntervals[min(attempt, len(rawTableDeletePollIntervals)-1)]
			select {
			case <-ctx.Done():
				return fmt.Errorf("interrupted while waiting for removal of tables from raw table: %w", context.Cause(ctx))
			case <-time.After(interval):
			}
			// HEADS UP!
			// This query is cheap and fast for as long as `condition` filters on the raw table's sorting key.
			// If that changes, we need a different polling method.
			// Checking active mutations was considered but discarded due to the imposed need to have access
			// on `system.mutations` table.
			var err error
			pendingRows, err = c.rawTableHasRows(ctx, probeQuery)
			if err != nil {
				return fmt.Errorf("unable to check removal of tables from raw table: %w", err)
			}
		}

		c.logger.Info("successfully removed entries for tables from raw table", slog.Any("tables", chunk))
	}

	return nil
}

func (c *ClickHouseConnector) rawTableHasRows(ctx context.Context, probeQuery string) (bool, error) {
	rows, err := c.query(ctx, probeQuery)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	hasRows := rows.Next()
	return hasRows, rows.Err()
}
