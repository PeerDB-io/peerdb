package connpostgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func (c *PostgresConnector) ValidateCheck(ctx context.Context) error {
	if err := pkg_pg.CheckUnsupportedDatabase(ctx, c.conn); err != nil {
		return err
	}

	pgversion, err := c.MajorVersion(ctx)
	if err != nil {
		return err
	}

	if pgversion < shared.POSTGRES_12 {
		return fmt.Errorf("postgres must be of PG12 or above. Current version: %d", pgversion)
	}
	return nil
}

func (c *PostgresConnector) CheckSourceTables(
	ctx context.Context,
	tableNames []*common.QualifiedTable,
	tableMappings []*protos.TableMapping,
	pubName string,
	noCDC bool,
	ctidSnapshotTables map[string]struct{},
) error {
	if c.conn == nil {
		return fmt.Errorf("check tables: conn is nil")
	}

	// Check that we can select from all tables
	tableArr := make([]string, 0, len(tableNames))
	var missingTables []common.QualifiedTable
	var childCheck childTablesCheck
	for idx, parsedTable := range tableNames {
		var row pgx.Row
		tableArr = append(tableArr, fmt.Sprintf(`(%s::text,%s::text)`,
			utils.QuoteLiteral(parsedTable.Namespace), utils.QuoteLiteral(parsedTable.Table)))

		selectedColumnsStr := "*"
		var selectedColumns []string
		if excludedColumns := tableMappings[idx].Exclude; len(excludedColumns) != 0 {
			var err error
			selectedColumns, err = c.GetSelectedColumns(ctx, parsedTable, excludedColumns)
			if err != nil {
				return fmt.Errorf("failed to get selected columns for SELECT check: %w", err)
			}
		}
		if _, ok := ctidSnapshotTables[tableMappings[idx].SourceTableIdentifier]; ok {
			if err := childCheck.add(parsedTable, selectedColumns); err != nil {
				return err
			}
		}
		if len(selectedColumns) != 0 {
			for i, col := range selectedColumns {
				selectedColumns[i] = common.QuoteIdentifier(col)
			}

			selectedColumnsStr = strings.Join(selectedColumns, ", ")
		}
		// Even LIMIT 0 plans and locks descendants without ONLY.
		if err := c.conn.QueryRow(ctx,
			fmt.Sprintf("SELECT %s FROM ONLY %s LIMIT 0", selectedColumnsStr, parsedTable),
		).Scan(&row); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == pgerrcode.UndefinedTable {
				missingTables = append(missingTables, *parsedTable)
				continue
			}
			return fmt.Errorf("failed to select from table %s: %w", parsedTable, err)
		}
	}
	if len(missingTables) > 0 {
		return common.NewSourceTablesMissingError(missingTables)
	}
	if err := c.checkChildTablesReadable(ctx, childCheck); err != nil {
		return err
	}

	if pubName != "" && !noCDC {
		// Check if publication exists
		var alltables bool
		if err := c.conn.QueryRow(ctx, "SELECT puballtables FROM pg_publication WHERE pubname=$1", pubName).Scan(&alltables); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("publication does not exist: %s", pubName)
			}
			return fmt.Errorf("error while checking for publication existence: %w", err)
		}

		if !alltables {
			// Check if tables belong to publication
			tableStr := strings.Join(tableArr, ",")

			rows, err := c.conn.Query(
				ctx,
				fmt.Sprintf(`select schemaname,tablename
				from (values %s) as input(schemaname,tablename)
				where not exists (
					select * from pg_publication_tables pub
					where pubname=$1 and pub.schemaname=input.schemaname and pub.tablename=input.tablename
				)`, tableStr),
				pubName,
			)
			if err != nil {
				return err
			}
			missing, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (common.QualifiedTable, error) {
				var qt common.QualifiedTable
				if err := row.Scan(&qt.Namespace, &qt.Table); err != nil {
					return common.QualifiedTable{}, err
				}
				return qt, nil
			})
			if err != nil {
				return err
			}

			if len(missing) != 0 {
				return common.NewTablesNotInPublicationError(pubName, missing)
			}
		} else {
			pgVersion, err := c.MajorVersion(ctx)
			if err != nil {
				return err
			}
			if err := pkg_pg.CheckTablesNotExcludedFromPublication(ctx, c.conn, int32(pgVersion), pubName, tableNames); err != nil {
				return err
			}
		}
	}

	return nil
}

// ctidSnapshotTables resolves partition keys like the snapshot flow and GetQRepPartitions do.
func (c *PostgresConnector) ctidSnapshotTables(
	ctx context.Context, cfg *protos.FlowConnectionConfigsCore,
) (map[string]struct{}, error) {
	if !cfg.DoInitialSnapshot {
		return nil, nil
	}
	defaults, err := c.GetDefaultPartitionKeyForTables(ctx, &protos.GetDefaultPartitionKeyForTablesInput{
		TableMappings: cfg.TableMappings,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get default partition keys: %w", err)
	}
	tables := make(map[string]struct{})
	for _, tm := range cfg.TableMappings {
		partitionKey := cmp.Or(tm.PartitionKey, defaults.TableDefaultPartitionKeyMapping[tm.SourceTableIdentifier])
		// a single partition is read in full through the parent
		if partitionKey == ctidColumnName && cfg.SnapshotNumPartitionsOverride != 1 {
			tables[tm.SourceTableIdentifier] = struct{}{}
		}
	}
	return tables, nil
}

// Columns are a JSON array per table because Postgres arrays can't be ragged; empty means all columns.
type childTablesCheck struct {
	schemas []string
	tables  []string
	columns []string
}

func (ct *childTablesCheck) add(table *common.QualifiedTable, selectedColumns []string) error {
	columnsJSON := ""
	if len(selectedColumns) != 0 {
		encoded, err := json.Marshal(selectedColumns)
		if err != nil {
			return fmt.Errorf("failed to encode selected columns of %s: %w", table, err)
		}
		columnsJSON = string(encoded)
	}
	ct.schemas = append(ct.schemas, table.Namespace)
	ct.tables = append(ct.tables, table.Table)
	ct.columns = append(ct.columns, columnsJSON)
	return nil
}

const maxUnreadableChildTablesInError = 5

// Snapshots read child tables directly, and a parent's SELECT grant doesn't cover them. Only tables with relhassubclass
// are expanded.
func (c *PostgresConnector) checkChildTablesReadable(ctx context.Context, check childTablesCheck) error {
	if len(check.tables) == 0 {
		return nil
	}
	// Mirrors the snapshot's reads: each non-partitioned descendant needs schema USAGE and SELECT on the table or read columns.
	rows, err := c.conn.Query(ctx, `
		WITH RECURSIVE selected(schema_name, table_name, columns_json) AS (
			SELECT * FROM unnest($1::text[], $2::text[], $3::text[])
		), roots AS (
			SELECT c.oid, s.schema_name, s.table_name,
				CASE WHEN s.columns_json = '' THEN NULL
				ELSE ARRAY(SELECT jsonb_array_elements_text(s.columns_json::jsonb)) END AS columns
			FROM selected s
			JOIN pg_namespace n ON n.nspname = s.schema_name
			JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = s.table_name
			WHERE c.relhassubclass
		), descendants(root_oid, oid) AS (
			SELECT r.oid, i.inhrelid FROM roots r JOIN pg_inherits i ON i.inhparent = r.oid
			UNION
			SELECT d.root_oid, i.inhrelid FROM descendants d JOIN pg_inherits i ON i.inhparent = d.oid
		)
		SELECT format('%I.%I', r.schema_name, r.table_name) AS parent_name,
			count(*)::int AS unreadable_count,
			(array_agg(format('%I.%I', ch.nspname, ch.relname) ORDER BY ch.nspname, ch.relname))[1:$4] AS unreadable_sample
		FROM descendants d
		JOIN roots r ON r.oid = d.root_oid
		-- the recursive CTE's row count is guessed, and a high guess makes the planner seq scan pg_class;
		-- OFFSET 0 keeps this an index lookup per descendant
		CROSS JOIN LATERAL (
			SELECT c.relname, c.relkind, c.relnamespace, n.nspname
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.oid = d.oid
			OFFSET 0
		) ch
		WHERE ch.relkind <> 'p'
		AND (
			NOT has_schema_privilege(ch.relnamespace, 'USAGE')
			OR NOT has_table_privilege(d.oid, 'SELECT') AND EXISTS (
				SELECT 1
				FROM pg_attribute a
				WHERE a.attrelid = d.oid AND a.attnum > 0 AND NOT a.attisdropped
				AND (r.columns IS NULL OR a.attname = ANY(r.columns))
				AND NOT has_column_privilege(d.oid, a.attnum, 'SELECT')
			)
		)
		GROUP BY r.schema_name, r.table_name
		ORDER BY r.schema_name, r.table_name`,
		check.schemas, check.tables, check.columns, maxUnreadableChildTablesInError)
	if err != nil {
		return fmt.Errorf("failed to check SELECT on child tables: %w", err)
	}
	var parentName string
	var unreadableCount int
	var unreadableSample []string
	var problems []string
	if _, err := pgx.ForEachRow(rows, []any{&parentName, &unreadableCount, &unreadableSample}, func() error {
		problem := fmt.Sprintf("%s (%s", parentName, strings.Join(unreadableSample, ", "))
		if more := unreadableCount - len(unreadableSample); more > 0 {
			problem += fmt.Sprintf(" and %d more", more)
		}
		problems = append(problems, problem+")")
		return nil
	}); err != nil {
		return fmt.Errorf("failed to check SELECT on child tables: %w", err)
	}
	if len(problems) > 0 {
		return fmt.Errorf("missing permissions on child tables of %s. The initial load reads them directly and they don't "+
			"inherit the parent's grants, please grant SELECT on each and USAGE on their schemas", strings.Join(problems, "; "))
	}
	return nil
}

func (c *PostgresConnector) CheckReplicationPermissions(ctx context.Context, username string) error {
	if c.conn == nil {
		return fmt.Errorf("check replication permissions: conn is nil")
	}

	serverVersion, err := shared.GetMajorVersion(ctx, c.conn)
	if err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	}

	inRecovery, err := c.IsInRecovery(ctx)
	if err != nil {
		return fmt.Errorf("failed to check if Postgres is in recovery: %w", err)
	}

	if err := pkg_pg.CheckWalLevel(ctx, c.conn); err != nil {
		return err
	}

	var replicationRes bool
	err = c.conn.QueryRow(ctx, "SELECT rolreplication FROM pg_roles WHERE rolname = $1", username).Scan(&replicationRes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			c.logger.Warn("No rows in pg_roles for user. Skipping rolereplication check",
				"username", username)
		} else {
			return err
		}
	}

	if !replicationRes {
		// RDS case: check pg_settings for rds.logical_replication
		var setting string
		err := c.conn.QueryRow(ctx, "SELECT setting FROM pg_settings WHERE name = 'rds.logical_replication'").Scan(&setting)
		if !errors.Is(err, pgx.ErrNoRows) {
			if err != nil || setting != "on" {
				return fmt.Errorf("rds.logical_replication setting must be enabled")
			}
		}
	}

	// max_wal_senders must be at least 2
	var insufficientMaxWalSenders bool
	if err := c.conn.QueryRow(ctx,
		"SELECT setting::int<2 FROM pg_settings WHERE name='max_wal_senders'",
	).Scan(&insufficientMaxWalSenders); err != nil {
		return err
	}

	if insufficientMaxWalSenders {
		return fmt.Errorf("max_wal_senders must be at least 2")
	}

	if inRecovery {
		if serverVersion < shared.POSTGRES_16 {
			return fmt.Errorf("cannot create replication slots on a standby server with version <16")
		}

		var hsFeedback bool
		if err := c.conn.QueryRow(
			ctx, "SELECT setting::bool FROM pg_settings WHERE name='hot_standby_feedback'",
		).Scan(&hsFeedback); err != nil {
			return fmt.Errorf("failed to check hot_standby_feedback: %w", err)
		}
		if !hsFeedback {
			return fmt.Errorf("hot_standby_feedback setting must be enabled on standby servers")
		}
	}

	return nil
}

func (c *PostgresConnector) CheckReplicationConnectivity(ctx context.Context, env map[string]string) error {
	// Check if we can create a replication connection
	conn, _, err := c.CreateReplConn(ctx, env)
	if err != nil {
		return fmt.Errorf("failed to create replication connection: %v", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "IDENTIFY_SYSTEM"); err != nil {
		return fmt.Errorf("failed to execute IDENTIFY_SYSTEM on replication connection: %w", err)
	}

	return conn.Close(ctx)
}

func (c *PostgresConnector) CheckPublicationCreationPermissions(ctx context.Context, srcTableNames []string) error {
	pubName := "_peerdb_tmp_test_publication_" + common.RandomString(5)
	if err := c.CreatePublication(ctx, srcTableNames, pubName); err != nil {
		return err
	}

	if _, err := c.conn.Exec(ctx, "DROP PUBLICATION "+common.QuoteIdentifier(pubName)); err != nil {
		return fmt.Errorf("failed to drop publication: %v", err)
	}
	return nil
}

func (c *PostgresConnector) ValidateMirrorSource(ctx context.Context, cfg *protos.FlowConnectionConfigsCore) error {
	noCDC := cfg.DoInitialSnapshot && cfg.InitialSnapshotOnly
	if !noCDC {
		// Check replication connectivity
		if err := c.CheckReplicationConnectivity(ctx, cfg.Env); err != nil {
			return fmt.Errorf("unable to establish replication connectivity: %w", err)
		}

		// Check permissions of postgres peer
		if err := c.CheckReplicationPermissions(ctx, c.Config.User); err != nil {
			return fmt.Errorf("failed to check replication permissions: %w", err)
		}
	}

	sourceTables := make([]*common.QualifiedTable, 0, len(cfg.TableMappings))
	sourceTableIdentifiers := make([]string, 0, len(cfg.TableMappings))
	for _, tableMapping := range cfg.TableMappings {
		parsedTable, parseErr := common.ParseTableIdentifier(tableMapping.SourceTableIdentifier)
		if parseErr != nil {
			return fmt.Errorf("invalid source table identifier: %w", parseErr)
		}

		sourceTables = append(sourceTables, parsedTable)
		sourceTableIdentifiers = append(sourceTableIdentifiers, tableMapping.SourceTableIdentifier)
	}

	ctidSnapshotTables, err := c.ctidSnapshotTables(ctx, cfg)
	if err != nil {
		return err
	}

	pubName := cfg.PublicationName
	// Check source tables before the publication, for better errors
	if err := c.CheckSourceTables(ctx, sourceTables, cfg.TableMappings, pubName, noCDC, ctidSnapshotTables); err != nil {
		return fmt.Errorf("provided source tables invalidated: %w", err)
	}

	if noCDC {
		return nil
	}

	if pubName == "" {
		srcTableNames := make([]string, 0, len(sourceTables))
		for _, srcTable := range sourceTables {
			srcTableNames = append(srcTableNames, srcTable.String())
		}

		if err := c.CheckPublicationCreationPermissions(ctx, srcTableNames); err != nil {
			return fmt.Errorf("invalid publication creation permissions: %w", err)
		}
	}

	if cfg.GetPostgresCdcConfig().GetReplicateDdl() {
		return ddl.CheckCapture(ctx, c.conn, sourceTableIdentifiers)
	}
	return nil
}

func (c *PostgresConnector) ValidateMirrorDestination(
	ctx context.Context,
	cfg *protos.FlowConnectionConfigsCore,
	tableNameSchemaMapping map[string]*protos.TableSchema,
) error {
	if cfg.Resync {
		return nil // no need to validate schema for resync, as we will create or replace the tables
	}

	// Normalize relies on MERGE (Postgres 15+) to keep unchanged TOAST values. The older
	// INSERT ... ON CONFLICT fallback writes NULL over them (or fails on NOT NULL columns),
	// so new mirrors must not target older versions. Resyncs return above so existing
	// mirrors on older destinations keep working.
	pgVersion, err := c.MajorVersion(ctx)
	if err != nil {
		return fmt.Errorf("failed to get destination Postgres version: %w", err)
	}
	if pgVersion < shared.POSTGRES_15 {
		return fmt.Errorf("destination Postgres version %d is not supported, Postgres 15 or later is required "+
			"so that unchanged TOAST values are preserved during CDC", pgVersion/10000)
	}

	if cfg.System == protos.TypeSystem_PG {
		schemaDump, err := internal.PeerDBPGAutomatedSchemaDump(ctx, cfg.Env)
		if err != nil {
			return err
		}
		if schemaDump {
			// pg_dump creates destination tables under source names
			for _, tm := range cfg.TableMappings {
				if tm.SourceTableIdentifier != tm.DestinationTableIdentifier {
					return fmt.Errorf("automated schema dump cannot map %s to %s, disable PEERDB_PG_AUTOMATED_SCHEMA_DUMP to rename tables",
						tm.SourceTableIdentifier, tm.DestinationTableIdentifier)
				}
			}
			return nil
		}
	}

	customTypeMapping, err := c.fetchCustomTypeMapping(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch custom type mapping: %w", err)
	}

	// Validate that all source columns exist in destination tables
	checkedSchemas := make(map[string]struct{})
	for _, tableMapping := range cfg.TableMappings {
		srcTableIdentifier := tableMapping.SourceTableIdentifier
		dstTableIdentifier := tableMapping.DestinationTableIdentifier

		if dstTableIdentifier == "" {
			return errors.New("destination table identifier is empty")
		}

		// Get the source table schema
		srcSchema, ok := tableNameSchemaMapping[srcTableIdentifier]
		if !ok {
			return fmt.Errorf("source table %s not found in schema mapping", srcTableIdentifier)
		}

		// Get destination table columns with types
		dstColumns, err := pkg_pg.GetDestinationTableSchema(ctx, c.conn, dstTableIdentifier, customTypeMapping)
		if err != nil {
			// If table doesn't exist, check that the schema does before continuing
			if errors.Is(err, pgx.ErrNoRows) || strings.Contains(err.Error(), "does not exist") {
				parsedDst, parseErr := common.ParseTableIdentifier(dstTableIdentifier)
				if parseErr != nil {
					return fmt.Errorf("invalid destination table identifier %s: %w", dstTableIdentifier, parseErr)
				}
				if _, alreadyChecked := checkedSchemas[parsedDst.Namespace]; !alreadyChecked {
					if schemaErr := pkg_pg.CheckSchemaExists(ctx, c.conn, parsedDst.Namespace); schemaErr != nil {
						return schemaErr
					}
					checkedSchemas[parsedDst.Namespace] = struct{}{}
				}
				continue
			}
			return fmt.Errorf("failed to get columns for destination table %s: %w", dstTableIdentifier, err)
		}

		if cfg.DoInitialSnapshot {
			parsedDst, err := common.ParseTableIdentifier(dstTableIdentifier)
			if err != nil {
				return fmt.Errorf("invalid destination table identifier %s: %w", dstTableIdentifier, err)
			}
			// snapshot upserts into extension tables, which come prepopulated
			extensionPkey, err := pkg_pg.ExtensionTablePrimaryKey(ctx, c.conn, *parsedDst)
			if err != nil {
				return err
			}
			if len(extensionPkey) == 0 {
				if err := pkg_pg.CheckTableEmpty(ctx, c.conn, dstTableIdentifier); err != nil {
					return err
				}
			}
		}

		// Check if all source columns exist in destination with matching types
		for _, srcField := range srcSchema.Columns {
			colName := srcField.Name

			// Skip excluded columns
			if slices.Contains(tableMapping.Exclude, colName) {
				continue
			}

			// Resolve rename if present
			columnMappings := make([]pkg_pg.ColumnMapping, 0, len(tableMapping.Columns))
			for _, col := range tableMapping.Columns {
				columnMappings = append(columnMappings, pkg_pg.ColumnMapping{
					SourceName:      col.SourceName,
					DestinationName: col.DestinationName,
				})
			}
			colName = pkg_pg.ResolveDestinationColumnName(colName, columnMappings)

			// Check if the column exists in destination
			if err := pkg_pg.CheckColumnExists(srcField.Name, colName, dstColumns, dstTableIdentifier); err != nil {
				return err
			}

			// Check type compatibility when using the PG type system
			if cfg.System == protos.TypeSystem_PG {
				dstCol := dstColumns[colName]
				if err := pkg_pg.CheckColumnTypeCompatibility(
					srcField.Name, srcField.Type, srcField.TypeModifier,
					colName, dstCol.TypeName, dstCol.TypeMod,
					dstTableIdentifier,
				); err != nil {
					return err
				}
			}
		}
	}

	return nil
}
