package postgres

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

const (
	postgres15 = 150000

	// firstNormalObjectId mirrors PostgreSQL's FirstNormalObjectId constant.
	// OIDs below this belong to system catalogs / built-in objects.
	firstNormalObjectId = 16384

	tableColumnAttributesBatchSize = 128
)

// TableColumnAttributes describes one column of a table, along with attributes of the table itself.
type TableColumnAttributes struct {
	Schema string
	Table  string
	Column string
	// TablePersistence is pg_class.relpersistence: p (permanent), u (unlogged) or t (temporary).
	TablePersistence    string
	IsGenerated         bool
	IsReplicaIdentity   bool
	TableInPublication  bool
	ColumnInPublication bool
	// TableHasReplicaIdentityFull does not look at partitions of the table.
	TableHasReplicaIdentityFull bool
	TableIsSystem               bool
	TableIsPartition            bool
	TableIsPartitioned          bool
}

// GetTableColumnAttributes returns one row per column of the given tables, ordered by schema, table and column.
// Tables that do not exist or have no columns return no rows.
// With an empty pubName every table and column counts as in the publication.
// serverVersion is server_version_num.
func GetTableColumnAttributes(
	ctx context.Context, conn *pgx.Conn, serverVersion int32, pubName string, tables []*common.QualifiedTable,
) ([]TableColumnAttributes, error) {
	query := tableColumnAttributesQuery(serverVersion, pubName != "")

	batch := &pgx.Batch{}
	for chunk := range slices.Chunk(tables, tableColumnAttributesBatchSize) {
		schemas := make([]string, 0, len(chunk))
		names := make([]string, 0, len(chunk))
		for _, table := range chunk {
			schemas = append(schemas, table.Namespace)
			names = append(names, table.Table)
		}
		batch.Queue(query, schemas, names, pubName)
	}

	results := conn.SendBatch(ctx, batch)
	defer results.Close()

	var attributes []TableColumnAttributes
	for range batch.Len() {
		rows, err := results.Query()
		if err != nil {
			return nil, fmt.Errorf("failed to get table column attributes: %w", err)
		}
		chunkAttributes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (TableColumnAttributes, error) {
			var a TableColumnAttributes
			err := row.Scan(&a.Schema, &a.Table, &a.Column, &a.IsGenerated, &a.IsReplicaIdentity, &a.TableInPublication,
				&a.ColumnInPublication, &a.TableHasReplicaIdentityFull, &a.TablePersistence, &a.TableIsSystem, &a.TableIsPartition,
				&a.TableIsPartitioned)
			return a, err
		})
		if err != nil {
			return nil, fmt.Errorf("failed to get table column attributes: %w", err)
		}
		attributes = append(attributes, chunkAttributes...)
	}
	return attributes, nil
}

func tableColumnAttributesQuery(serverVersion int32, hasPublication bool) string {
	tableInPublication := "true"
	columnInPublication := "true"
	pubNamespaceJoin := ""
	if hasPublication {
		allTables := "COALESCE(p.puballtables, false)"
		inPublicationRel := "pr.prrelid IS NOT NULL"
		if serverVersion >= postgres19 {
			// FOR ALL TABLES EXCEPT was added in PG 19. Excluding a partitioned table also excludes its partitions.
			// pg_partition_ancestors returns nothing for a table that is neither partitioned nor a partition.
			allTables = `(COALESCE(p.puballtables, false) AND NOT EXISTS (
				SELECT FROM pg_publication_rel ex
				WHERE ex.prpubid = p.oid AND ex.prexcept
				AND (ex.prrelid = t.oid OR ex.prrelid IN (SELECT relid FROM pg_partition_ancestors(t.oid)))
			))`
			inPublicationRel = "(pr.prrelid IS NOT NULL AND NOT pr.prexcept)"
		}
		tableInPublication = allTables + " OR " + inPublicationRel
		if serverVersion >= postgres15 {
			// pg_publication_namespace and FOR TABLES IN SCHEMA were added in PG 15
			tableInPublication = allTables + " OR pn.pnnspid IS NOT NULL OR " + inPublicationRel
			columnInPublication = "COALESCE(pn.pnnspid IS NOT NULL OR pr.prattrs IS NULL OR a.attnum = ANY(pr.prattrs), false)"
			pubNamespaceJoin = `LEFT JOIN pg_publication_namespace pn
		ON pn.pnpubid = p.oid
		AND pn.pnnspid = n.oid`
		}
	}

	return fmt.Sprintf(`
		WITH table_list(schema_name, table_name) AS (
			SELECT unnest($1::text[]), unnest($2::text[])
		)
		SELECT
		n.nspname,
		t.relname,
		a.attname,
		(a.attgenerated <> ''),
		EXISTS (
			SELECT 1
			FROM pg_index idx
			WHERE idx.indrelid = a.attrelid
			AND idx.indisvalid AND idx.indisready AND idx.indislive
			AND a.attnum = ANY(idx.indkey)
			AND ( (idx.indisprimary AND t.relreplident = 'd')
					OR idx.indisreplident )
		),
		%s AS table_in_publication,
		%s AS column_in_publication,
		(t.relreplident = 'f'),
		t.relpersistence::text,
		(t.oid < %d),
		t.relispartition,
		(t.relkind = 'p')
		FROM table_list tl
		JOIN pg_namespace n ON n.nspname = tl.schema_name
		JOIN pg_class     t ON t.relname = tl.table_name AND t.relnamespace = n.oid
		JOIN pg_attribute a ON a.attrelid = t.oid
		LEFT JOIN pg_publication p
		ON p.pubname = $3
		LEFT JOIN pg_publication_rel pr
		ON pr.prpubid = p.oid
		AND pr.prrelid = t.oid
		%s
		WHERE t.relkind IN ('r','p')
		AND a.attnum > 0
		AND NOT a.attisdropped
		ORDER BY n.nspname, t.relname, a.attname;`, tableInPublication, columnInPublication, firstNormalObjectId, pubNamespaceJoin)
}
