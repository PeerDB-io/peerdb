package connpostgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

/*
normalizeBatch applies one batch to the destination in one transaction, with the same number of
round trips however many tables the batch has:

 1. BEGIN
 2. readBatchTables: one query that lists the batch's tables and reads how each must be applied
 3. one pipeline with every table's statements and the metadata update
 4. COMMIT

pgx adds a round trip before 2 or 3 when they have statements it hasn't prepared on this connection yet.
Every decision that needs a result from the server, like replaying a table whose MERGE conflicts, is made
by the server inside a statement, so a batch never waits on the client in between.
*/
func (c *PostgresConnector) normalizeBatch(
	ctx context.Context,
	batchID int64,
	req *model.NormalizeRecordsRequest,
	gen *normalizeStmtGenerator,
) (int, error) {
	tx, err := c.conn.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("error starting transaction for normalizing records: %w", err)
	}
	defer shared.RollbackTx(tx, c.logger)

	tables, err := c.readBatchTables(ctx, tx, batchID, gen)
	if err != nil {
		return 0, err
	}
	statements := c.planBatch(batchID, req.FlowJobName, tables, gen)
	rows, err := c.runBatch(ctx, tx, batchID, statements)
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to commit normalize transaction: %w", err)
	}
	return rows, nil
}

// _peerdb_record_type of a raw row for a TRUNCATE; 0, 1 and 2 are insert, update and delete
const truncateRecordType = 3

// batchTable is a destination table with changes in the batch.
type batchTable struct {
	name string
	// an update in the batch changes the row's primary key, or a delete has no primary key; see batchTablesSQL
	primaryKeyMoves bool
	// the source truncated the table during the batch
	truncated bool
	destinationTableIndexInfo
}

type destinationTableIndexInfo struct {
	// a non-partial unique index on the destination uses only the (source) primary key columns,
	// so matching on the key finds at most one row
	isPrimaryKeyUnique bool
	// the destination has another immediate (non-deferrable) unique or exclusion index,
	// so a batch-final MERGE can collide on intermediate states (23505/23P01)
	hasSecondaryUniqueIndex bool
}

/*
batchTablesSQL lists the destination tables of batch $1. $2 has every mirror table:
{"<table>": {"q": "<quoted table name>", "k": ["<primary key column>", ...]}}.

For each table it returns:

primary_key_moves: a MERGE on the primary key would apply the batch wrongly, because of
 1. an update whose old tuple has a different primary key than its new tuple, i.e. the row moved to a new key, or
 2. a delete without a primary key value. This happens when the source's replica identity was changed to
    another index after the mirror was set up: pgoutput then sends only that index's columns, and a MERGE on the
    primary key would never match the row, losing the delete.
    Only deletes and updates with an old tuple (has_old_tuple) can do either. jsonb || lets the right side win,
    so _peerdb_data || _peerdb_match_data has the old key if the old tuple has one, else the new key.

pk_unique and secondary_unique, from the destination's indexes, where keyed counts how many of an index's
key columns are primary key columns:
  - pk_unique: some non-partial unique index uses only primary key columns.
  - secondary_unique: some immediate unique/exclusion index other than the one on exactly the primary key.
  - A table that doesn't exist has neither, and its MERGE reports the error.
*/
const batchTablesSQL = `WITH mirror_tables AS (
	SELECT t.name, t.v->>'q' AS quoted_name, ARRAY(SELECT jsonb_array_elements_text(t.v->'k')) AS keys
	FROM jsonb_each($2::jsonb) t(name, v)
), batch_tables AS (
	SELECT x._peerdb_destination_table_name AS name,
		bool_or(x._peerdb_record_type = 2 OR x._peerdb_record_type = 1 AND x._peerdb_match_data <> '{}') AS has_old_tuple,
		bool_or(x._peerdb_record_type = 1 AND x._peerdb_match_data IS DISTINCT FROM '{}' AND EXISTS(SELECT FROM unnest(m.keys) k
				WHERE (x._peerdb_data || x._peerdb_match_data)->k IS DISTINCT FROM x._peerdb_data->k)
			OR x._peerdb_record_type = 2 AND EXISTS(SELECT FROM unnest(m.keys) k WHERE x._peerdb_data->>k IS NULL)) AS key_moved,
		bool_or(x._peerdb_record_type = 3) AS truncated
	FROM %s.%s x LEFT JOIN mirror_tables m ON m.name = x._peerdb_destination_table_name
	WHERE x._peerdb_batch_id = $1
	GROUP BY 1
)
SELECT b.name, coalesce(b.has_old_tuple AND b.key_moved, false) AS primary_key_moves, b.truncated,
	coalesce(d.pk_unique, false), coalesce(d.secondary_unique, false)
FROM batch_tables b LEFT JOIN mirror_tables m ON m.name = b.name LEFT JOIN LATERAL (
	SELECT bool_or(indisunique AND indpred IS NULL AND keyed = indnkeyatts) AS pk_unique,
		bool_or((indisunique OR indisexclusion) AND indimmediate
			AND NOT (indpred IS NULL AND keyed = indnkeyatts AND keyed = cardinality(m.keys))) AS secondary_unique
	FROM (SELECT i.*, (SELECT count(*) FROM pg_attribute a WHERE a.attrelid = i.indrelid
			AND a.attnum = ANY((i.indkey::int2[])[0:i.indnkeyatts-1]) AND a.attname = ANY(m.keys)) AS keyed
		FROM pg_index i WHERE i.indrelid = to_regclass(m.quoted_name)) i
) d ON true`

// readBatchTables returns the batch's destination tables, with what batchTablesSQL reads about each.
func (c *PostgresConnector) readBatchTables(
	ctx context.Context, tx pgx.Tx, batchID int64, gen *normalizeStmtGenerator,
) ([]batchTable, error) {
	type mirrorTable struct {
		QuotedName  string   `json:"q"`
		PrimaryKeys []string `json:"k"`
	}
	mirrorTables := make(map[string]mirrorTable, len(gen.tableSchemaMapping))
	for name, schema := range gen.tableSchemaMapping {
		parsed, err := common.ParseTableIdentifier(name)
		if err != nil {
			return nil, err
		}
		// a table without a primary key has nil PrimaryKeyColumns, which must be [] rather than null in the JSON
		mirrorTables[name] = mirrorTable{QuotedName: parsed.String(), PrimaryKeys: append([]string{}, schema.PrimaryKeyColumns...)}
	}
	mirrorTablesJSON, err := json.Marshal(mirrorTables)
	if err != nil {
		return nil, err
	}

	rows, err := tx.Query(ctx, fmt.Sprintf(batchTablesSQL, c.metadataSchema, gen.rawTableName), batchID, string(mirrorTablesJSON))
	if err != nil {
		return nil, fmt.Errorf("error while retrieving table names for normalization: %w", err)
	}
	tables, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (batchTable, error) {
		var t batchTable
		return t, row.Scan(&t.name, &t.primaryKeyMoves, &t.truncated, &t.isPrimaryKeyUnique, &t.hasSecondaryUniqueIndex)
	})
	if err != nil {
		return nil, fmt.Errorf("error while retrieving table names for normalization: %w", err)
	}
	return slices.DeleteFunc(tables, func(t batchTable) bool {
		if _, ok := gen.tableSchemaMapping[t.name]; !ok {
			c.logger.Warn("table not found in table to schema mapping", "table", t.name)
			return true
		}
		return false
	}), nil
}

// batchStatement is one statement of the batch's pipeline. Every statement's SQL is different from the others'.
type batchStatement struct {
	sql string
	// table is the destination table the statement applies, empty for the batch's own statements
	table string
	// what failed, for the error of a statement that applies no table
	failure string
	args    []any
	// the statement's rows count toward the rows the batch reports
	countRows bool
}

func (s batchStatement) wrapError(err error) error {
	if s.table != "" {
		return fmt.Errorf("error executing normalize statement for table %s: %w", s.table, err)
	}
	return fmt.Errorf("%s: %w", s.failure, err)
}

// normalizeBatchIDSetting carries the batch ID into the DO blocks, which can't take parameters.
// Reading the ID from a setting keeps a block's text the same from batch to batch, so pgx prepares it once.
const normalizeBatchIDSetting = "peerdb.normalize_batch_id"

// planBatch returns every statement of the batch's pipeline, in order.
func (c *PostgresConnector) planBatch(
	batchID int64, flowJobName string, tables []batchTable, gen *normalizeStmtGenerator,
) []batchStatement {
	var statements []batchStatement
	if slices.ContainsFunc(tables, func(t batchTable) bool { return gen.tableSchemaMapping[t.name].System == protos.TypeSystem_PG }) {
		statements = append(statements, batchStatement{
			sql:     setSessionReplicaRoleSQL,
			failure: "failed to set session_replication_role to replica",
		}, batchStatement{
			sql:     "SELECT set_config('" + normalizeBatchIDSetting + "', $1, true)",
			args:    []any{strconv.FormatInt(batchID, 10)},
			failure: "failed to set the normalize batch ID",
		})
	}

	gen.dst = make(map[string]destinationTableIndexInfo, len(tables))
	gen.truncated = make(map[string]struct{})
	for _, t := range tables {
		gen.dst[t.name] = t.destinationTableIndexInfo
		if t.truncated {
			gen.truncated[t.name] = struct{}{}
		}
	}
	statements = append(statements, truncateStatements(tables, gen)...)
	for _, t := range tables {
		statements = append(statements, tableStatements(batchID, t, gen)...)
	}

	return append(statements, batchStatement{
		sql:     fmt.Sprintf(updateMetadataForNormalizeRecordsSQL, c.metadataSchema, mirrorJobsTableIdentifier),
		args:    []any{batchID, flowJobName},
		failure: "failed to update metadata for NormalizeTables",
	})
}

/*
truncateStatements empties the tables the source truncated during the batch; each table then applies only its
changes after its last TRUNCATE. The tables are truncated in one statement, so foreign keys between tables truncated
together don't stop it. With soft delete, the rows are marked deleted instead, as a DELETE would be.
*/
func truncateStatements(tables []batchTable, gen *normalizeStmtGenerator) []batchStatement {
	var truncated []string
	for _, t := range tables {
		if t.truncated {
			parsed, _ := common.ParseTableIdentifier(t.name)
			truncated = append(truncated, parsed.String())
		}
	}
	if len(truncated) == 0 {
		return nil
	}
	softDelete, syncedAt := gen.peerdbCols.SoftDeleteColName, gen.peerdbCols.SyncedAtColName
	if softDelete == "" {
		return []batchStatement{{
			sql: "TRUNCATE " + strings.Join(truncated, ", "), failure: "failed to truncate " + strings.Join(truncated, ", "),
		}}
	}
	set := common.QuoteIdentifier(softDelete) + " = TRUE"
	if syncedAt != "" {
		set += ", " + common.QuoteIdentifier(syncedAt) + " = CURRENT_TIMESTAMP"
	}
	statements := make([]batchStatement, 0, len(truncated))
	for _, table := range truncated {
		statements = append(statements, batchStatement{
			sql:     fmt.Sprintf("UPDATE %s SET %s WHERE %s IS NOT TRUE", table, set, common.QuoteIdentifier(softDelete)),
			failure: "failed to mark the rows of truncated table " + table + " deleted",
		})
	}
	return statements
}

/*
tableStatements returns the statements that apply table t's changes in the batch, in one of three ways:

  - Replay every change in source order, when the MERGE, which keeps only the last change per key and matches on
    the new key, would be wrong: replica identity full without a unique key on the destination, keys that move
    within the batch, or user columns sharing the raw table's _peerdb_ prefix.
  - MERGE, and replay in source order if it conflicts, when the destination has another unique index.
  - MERGE.

The replays run only for the PG type system. Rows of a replay aren't counted.
*/
func tableStatements(batchID int64, t batchTable, gen *normalizeStmtGenerator) []batchStatement {
	schema := gen.tableSchemaMapping[t.name]
	isPgTypeSystem := schema.System == protos.TypeSystem_PG
	hasPeerDBPrefixedColumn := slices.ContainsFunc(schema.Columns, func(col *protos.FieldDescription) bool {
		return strings.HasPrefix(col.Name, "_peerdb_")
	})

	switch {
	case isPgTypeSystem && (schema.IsReplicaIdentityFull && !t.isPrimaryKeyUnique || t.primaryKeyMoves || hasPeerDBPrefixedColumn):
		return []batchStatement{{sql: gen.generateOrderedStatement(t.name), table: t.name}}
	case isPgTypeSystem && t.hasSecondaryUniqueIndex:
		return []batchStatement{{sql: gen.generateMergeOrReplayStatement(t.name), table: t.name}}
	default:
		var statements []batchStatement
		for _, sql := range gen.generateNormalizeStatements(t.name) {
			statements = append(statements, batchStatement{sql: sql, args: []any{batchID, t.name}, table: t.name, countRows: true})
		}
		return statements
	}
}

// runBatch sends the statements as one pipeline and returns the rows they changed.
func (c *PostgresConnector) runBatch(ctx context.Context, tx pgx.Tx, batchID int64, statements []batchStatement) (int, error) {
	batch := &pgx.Batch{}
	for _, s := range statements {
		batch.Queue(s.sql, s.args...)
	}
	results := tx.SendBatch(ctx, batch)
	defer results.Close()

	rows := 0
	for i, s := range statements {
		ct, err := results.Exec()
		if err != nil {
			failed := statements[failedStatement(statements, i, err)]
			c.logger.Error("error executing normalize statement",
				slog.Int64("batchID", batchID), slog.String("destinationTableName", failed.table), slog.Any("error", err))
			return 0, failed.wrapError(err)
		}
		if s.countRows {
			rows += int(ct.RowsAffected())
		}
	}
	return rows, results.Close()
}

/*
failedStatement returns the index of the statement that err belongs to.

A server error belongs to the statement whose result was being read. But pgx prepares and encodes every
statement of a pipeline before it runs any of them, and a failure there surfaces on the first read, whichever
statement it belongs to. That error carries the statement's SQL, which finds the statement, as no two
statements of a batch have the same SQL: each table's statements name the table.
*/
func failedStatement(statements []batchStatement, read int, err error) int {
	var preprocessing pgx.ErrPreprocessingBatch
	if !errors.As(err, &preprocessing) {
		return read
	}
	if i := slices.IndexFunc(statements, func(s batchStatement) bool { return s.sql == preprocessing.SQL() }); i >= 0 {
		return i
	}
	return read
}
