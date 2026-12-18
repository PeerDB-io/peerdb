package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

var yugabyteVersionPattern = regexp.MustCompile(`^PostgreSQL \d+(?:\.\d+)*-YB-\d+(?:\.\d+)*-`)

func IsYugabyteVersion(version string) bool {
	return yugabyteVersionPattern.MatchString(version)
}

func CheckUnsupportedDatabase(ctx context.Context, conn *pgx.Conn) error {
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		return fmt.Errorf("failed to get postgres version: %w", err)
	}

	if IsYugabyteVersion(version) {
		return fmt.Errorf("YugabyteDB is not supported")
	}

	return nil
}

// CheckWalLevel checks that the server's WAL level allows logical decoding.
// From PG19 a primary with wal_level=replica enables logical decoding on the first logical slot,
// and a standby can decode only once its primary has.
func CheckWalLevel(ctx context.Context, conn *pgx.Conn) error {
	serverVersion, err := GetMajorVersion(ctx, conn)
	if err != nil {
		return err
	}
	var inRecovery bool
	if err := conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return fmt.Errorf("failed to check if Postgres is in recovery: %w", err)
	}
	var walLevel string
	if err := conn.QueryRow(ctx, "SHOW wal_level").Scan(&walLevel); err != nil {
		return err
	}
	var effectiveWalLevel string
	if serverVersion >= POSTGRES_19 && inRecovery {
		if err := conn.QueryRow(ctx, "SHOW effective_wal_level").Scan(&effectiveWalLevel); err != nil {
			return err
		}
	}
	return checkWalLevel(serverVersion, inRecovery, walLevel, effectiveWalLevel)
}

func checkWalLevel(serverVersion PGVersion, inRecovery bool, walLevel string, effectiveWalLevel string) error {
	pg19AndAbove := serverVersion >= POSTGRES_19
	switch {
	case !pg19AndAbove && walLevel != "logical":
		return errors.New("wal_level is not logical")
	case pg19AndAbove && inRecovery && effectiveWalLevel != "logical":
		return fmt.Errorf("effective_wal_level is %q on the standby, logical decoding must be enabled on the primary", effectiveWalLevel)
	case pg19AndAbove && walLevel != "replica" && walLevel != "logical":
		return fmt.Errorf("wal_level is %q, must be replica or logical", walLevel)
	default:
		return nil
	}
}

// CheckTablesNotExcludedFromPublication rejects tables that a FOR ALL TABLES publication leaves out
// with EXCEPT, which Postgres 19 added. Excluding a partitioned table also excludes its partitions.
func CheckTablesNotExcludedFromPublication(
	ctx context.Context, conn *pgx.Conn, serverVersion PGVersion, pubName string, tables []*common.QualifiedTable,
) error {
	if serverVersion < POSTGRES_19 {
		return nil
	}

	schemas := make([]string, 0, len(tables))
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		schemas = append(schemas, table.Namespace)
		names = append(names, table.Table)
	}
	rows, err := conn.Query(ctx, `SELECT input.schemaname, input.tablename
		FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS input(schemaname, tablename, ord)
		JOIN pg_namespace n ON n.nspname = input.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = input.tablename
		WHERE EXISTS (
			SELECT FROM pg_publication p
			JOIN pg_publication_rel pr ON pr.prpubid = p.oid
			WHERE p.pubname = $1 AND pr.prexcept
				AND (pr.prrelid = c.oid OR pr.prrelid IN (SELECT relid FROM pg_partition_ancestors(c.oid)))
		)
		ORDER BY input.ord`, pubName, schemas, names)
	if err != nil {
		return fmt.Errorf("failed to check tables excluded from publication: %w", err)
	}
	excluded, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (common.QualifiedTable, error) {
		var table common.QualifiedTable
		err := row.Scan(&table.Namespace, &table.Table)
		return table, err
	})
	if err != nil {
		return fmt.Errorf("failed to check tables excluded from publication: %w", err)
	}
	if len(excluded) != 0 {
		return common.NewTablesNotInPublicationError(pubName, excluded)
	}
	return nil
}

// CheckChildTablesReadable rejects descendants of tables that a CTID-partitioned snapshot reads directly,
// where a parent's SELECT grant doesn't apply, and that lack schema USAGE or table-level SELECT.
func CheckChildTablesReadable(ctx context.Context, conn *pgx.Conn, tables []*common.QualifiedTable) error {
	if len(tables) == 0 {
		return nil
	}
	schemas := make([]string, 0, len(tables))
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		schemas = append(schemas, table.Namespace)
		names = append(names, table.Table)
	}
	// Only tables with relhassubclass are expanded.
	rows, err := conn.Query(ctx, `
		WITH RECURSIVE descendants(oid) AS (
			SELECT i.inhrelid
			FROM unnest($1::text[], $2::text[]) AS selected(schema_name, table_name)
			JOIN pg_namespace n ON n.nspname = selected.schema_name
			JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = selected.table_name
			JOIN pg_inherits i ON i.inhparent = c.oid
			WHERE c.relhassubclass
			UNION
			SELECT i.inhrelid FROM descendants d JOIN pg_inherits i ON i.inhparent = d.oid
		)
		SELECT ch.nspname, ch.relname
		FROM descendants d
		-- the recursive CTE's row count is guessed, and a high guess makes the planner seq scan pg_class;
		-- OFFSET 0 keeps this an index lookup per descendant
		CROSS JOIN LATERAL (
			SELECT c.relname, c.relkind, c.relnamespace, n.nspname
			FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.oid = d.oid
			OFFSET 0
		) ch
		WHERE ch.relkind = 'r'
		AND (NOT has_schema_privilege(ch.relnamespace, 'USAGE') OR NOT has_table_privilege(d.oid, 'SELECT'))
		ORDER BY ch.nspname, ch.relname`, schemas, names)
	if err != nil {
		return fmt.Errorf("failed to check SELECT on child tables: %w", err)
	}
	unreadable, err := pgx.CollectRows(rows, pgx.RowToStructByPos[common.QualifiedTable])
	if err != nil {
		return fmt.Errorf("failed to check SELECT on child tables: %w", err)
	}
	if len(unreadable) != 0 {
		return common.NewChildTablesNotReadableError(unreadable)
	}
	return nil
}
