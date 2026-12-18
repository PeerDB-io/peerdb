package connpostgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
)

// Normalize for mirrors that replicate DDL: connectors/postgres/ddl applies the DDL between the
// DDL segments of each batch, and this merges each segment with the usual batch statements,
// narrowed to the segment's raw rows by ddlSegmentFilter.

// normalizeDDLSegmentSetting carries the DDL segment into the DO blocks, as normalizeBatchIDSetting
// does the batch ID, so a block's text is the same for every segment.
const normalizeDDLSegmentSetting = "peerdb.normalize_ddl_segment"

// ddlSegmentFilter returns the condition that narrows a read of the raw table to the DDL segment
// being merged, or "" for mirrors that don't replicate DDL. alias qualifies the raw table's
// columns, and segment is the statement's SQL for the segment.
func (n *normalizeStmtGenerator) ddlSegmentFilter(alias string, segment string) string {
	if n.ddlSegment == nil {
		return ""
	}
	return " AND " + alias + ddl.SeqColumn + " = " + segment
}

// ddlNormalizer merges the DDL segments of a batch for ddl.Applier.Normalize.
type ddlNormalizer struct {
	c   *PostgresConnector
	req *model.NormalizeRecordsRequest
	gen *normalizeStmtGenerator
}

func (n *ddlNormalizer) PrepareBatch(ctx context.Context, batchID int64) error {
	unchangedToastColumnsMap, err := n.c.getTableNametoUnchangedCols(ctx, n.req.FlowJobName, batchID)
	if err != nil {
		return err
	}
	n.gen.unchangedToastColumnsMap = unchangedToastColumnsMap
	return nil
}

// MergeSegment plans the batch's statements with this segment's schemas and runs them on the
// segment's raw rows. The destination's indexes are read again for every segment, as DDL
// before it may have changed them.
func (n *ddlNormalizer) MergeSegment(
	ctx context.Context, tx pgx.Tx, batchID int64, segment int32, schemas map[string]*protos.TableSchema,
) (int, error) {
	n.gen.tableSchemaMapping = schemas
	n.gen.ddlSegment = &segment
	tables, err := n.c.readBatchTables(ctx, tx, batchID, n.gen)
	if err != nil {
		return 0, err
	}
	if len(tables) == 0 {
		return 0, nil
	}
	// concurrently is false: a table's segments must apply in order with the DDL between them, all in tx
	statements, _ := n.c.planBatch(batchID, tables, n.gen, false)
	rows, err := n.c.runBatch(ctx, tx, batchID, statements)
	if err != nil {
		return 0, fmt.Errorf("DDL segment %d: %w", segment, err)
	}
	return rows, nil
}

func (n *ddlNormalizer) SchemasChanged(ctx context.Context, tx pgx.Tx, tables []string) error {
	identity, err := getAlwaysIdentityColumns(ctx, tx, tables)
	if err != nil {
		return err
	}
	if n.gen.alwaysIdentityColumns == nil {
		n.gen.alwaysIdentityColumns = make(map[string][]string, len(tables))
	}
	for _, table := range tables {
		n.gen.alwaysIdentityColumns[table] = identity[table]
	}
	return nil
}

func (n *ddlNormalizer) FinishBatch(ctx context.Context, tx pgx.Tx, batchID int64) error {
	if _, err := tx.Exec(ctx, fmt.Sprintf(updateMetadataForNormalizeRecordsSQL, n.c.metadataSchema, mirrorJobsTableIdentifier),
		batchID, n.req.FlowJobName); err != nil {
		return fmt.Errorf("failed to update metadata for NormalizeTables: %w", err)
	}
	return nil
}

// normalizeRecordsWithDDL is NormalizeRecords for mirrors that replicate DDL.
func (c *PostgresConnector) normalizeRecordsWithDDL(
	ctx context.Context, req *model.NormalizeRecordsRequest, normBatchID int64, gen *normalizeStmtGenerator,
) (ddl.NormalizeResult, error) {
	return c.ddlApplier().Normalize(ctx, &ddl.NormalizeRequest{
		CatalogSchemas:    req.TableNameSchemaMapping,
		FlowJobName:       req.FlowJobName,
		RawTable:          getRawTableIdentifier(req.FlowJobName),
		SoftDeleteColName: req.SoftDeleteColName,
		SyncedAtColName:   req.SyncedAtColName,
		TableMappings:     req.TableMappings,
		StartBatchID:      normBatchID + 1,
		EndBatchID:        req.SyncBatchID,
	}, &ddlNormalizer{c: c, req: req, gen: gen})
}
