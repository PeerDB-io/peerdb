package connpostgres

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// Applying a source TRUNCATE on a Postgres destination. The source reports which destination tables it emptied;
// sync writes a raw row per table, and normalize empties them before applying the rest of the batch.

// _peerdb_record_type of a raw row for a TRUNCATE; 0, 1 and 2 are insert, update and delete
const truncateRecordType = 3

/*
truncateRows returns the raw rows for a TRUNCATE on the source: one per table, with the same timestamp, as normalize
truncates them together. Mirrors created before InternalVersion_PostgresTruncate ignore TRUNCATE, as they always did.

A TRUNCATE of only a partition or inheritance child can't be applied: its rows are part of the parent's destination
table, mixed with the other children's. Emptying the parent would lose them, and ignoring it would keep rows the source
no longer has, so it's an error.
*/
func truncateRows[Items model.Items](version uint32, batchID int64, record *model.TruncateRecord[Items]) ([][]any, error) {
	if version < shared.InternalVersion_PostgresTruncate {
		return nil, nil
	}
	if len(record.ChildOnlyDestinationTableNames) > 0 {
		return nil, fmt.Errorf("TRUNCATE of a partition or inheritance child of %s can't be applied to the destination, "+
			"where the child's rows are part of the parent table: resync the table",
			strings.Join(record.ChildOnlyDestinationTableNames, ", "))
	}
	timestamp := time.Now().UnixNano()
	rows := make([][]any, 0, len(record.DestinationTableNames))
	for _, table := range record.DestinationTableNames {
		rows = append(rows, []any{uuid.New(), timestamp, table, "{}", truncateRecordType, "{}", batchID, ""})
	}
	return rows, nil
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
rawRowsFilter returns what a statement adds to its filter on the batch's raw rows of dstTable: the DDL segment
(ddlSegmentFilter), and for a table with a TRUNCATE in the batch, only the rows after its last one. Everything before
that TRUNCATE is gone on the source, and normalize truncates the destination table before applying the rest. alias
qualifies the raw table's columns ("" or "x."), and batch, table and segment are the statement's SQL for the batch ID,
table name and DDL segment.
*/
func (n *normalizeStmtGenerator) rawRowsFilter(dstTable string, alias string, batch string, table string, segment string) string {
	filter := n.ddlSegmentFilter(alias, segment)
	if _, ok := n.truncated[dstTable]; !ok {
		return filter
	}
	return filter + fmt.Sprintf(` AND %[1]s_peerdb_record_type <> %[2]d AND %[1]s_peerdb_timestamp > `+
		`(SELECT max(t._peerdb_timestamp) FROM %[3]s.%[4]s t
		WHERE t._peerdb_batch_id = %[5]s AND t._peerdb_destination_table_name = %[6]s AND t._peerdb_record_type = %[2]d%[7]s)`,
		alias, truncateRecordType, n.metadataSchema, n.rawTableName, batch, table, n.ddlSegmentFilter("t.", segment))
}
