package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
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
) error {
	if c.conn == nil {
		return fmt.Errorf("check tables: conn is nil")
	}

	pgVersion, err := c.MajorVersion(ctx)
	if err != nil {
		return err
	}

	cfg := pkg_pg.SourceTablesConfig{
		Tables: make([]pkg_pg.SourceTable, 0, len(tableNames)),
		CDC:    !noCDC,
	}
	if !noCDC {
		cfg.Publication = pubName
	}
	for idx, table := range tableNames {
		cfg.Tables = append(cfg.Tables, pkg_pg.SourceTable{Table: *table, ExcludedColumns: tableMappings[idx].Exclude})
	}
	_, err = pkg_pg.ValidateSourceTables(ctx, c.conn, int32(pgVersion), cfg)
	return err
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
	for _, tableMapping := range cfg.TableMappings {
		parsedTable, parseErr := common.ParseTableIdentifier(tableMapping.SourceTableIdentifier)
		if parseErr != nil {
			return fmt.Errorf("invalid source table identifier: %w", parseErr)
		}

		sourceTables = append(sourceTables, parsedTable)
	}

	if err := c.CheckSourceTables(ctx, sourceTables, cfg.TableMappings, cfg.PublicationName, noCDC); err != nil {
		return fmt.Errorf("provided source tables invalidated: %w", err)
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

	if cfg.System == protos.TypeSystem_PG && cfg.Env["PEERDB_PG_AUTOMATED_SCHEMA_DUMP"] == "true" {
		return nil // pg_dump will create the schema and tables on the destination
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
