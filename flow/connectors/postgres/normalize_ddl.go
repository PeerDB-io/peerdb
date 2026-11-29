package connpostgres

import (
	"context"
	"fmt"
	"regexp"
	"strconv"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
)

// Normalize for mirrors that replicate DDL: connectors/postgres/ddl applies the DDL between the
// DDL segments of each batch, and this merges each segment with the usual batch statements,
// narrowed to the segment's raw rows.

func (c *PostgresConnector) ddlApplier() *ddl.Applier {
	return ddl.NewApplier(c.conn, c.logger, c.metadataSchema)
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
	tables, err := n.c.readBatchTables(ctx, tx, batchID, n.gen)
	if err != nil {
		return 0, err
	}
	if len(tables) == 0 {
		return 0, nil
	}
	// mirrors that replicate DDL use the PG type system; the replays read the batch ID from this setting
	statements := []batchStatement{{
		sql:     "SELECT set_config('" + normalizeBatchIDSetting + "', $1, true)",
		args:    []any{strconv.FormatInt(batchID, 10)},
		failure: "failed to set the normalize batch ID",
	}}
	n.gen.dst = make(map[string]destinationTableIndexInfo, len(tables))
	for _, t := range tables {
		n.gen.dst[t.name] = t.destinationTableIndexInfo
		for _, s := range tableStatements(batchID, t, n.gen) {
			if s.sql, err = restrictToDDLSegment(s.sql, segment); err != nil {
				return 0, err
			}
			statements = append(statements, s)
		}
	}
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

// rawBatchFilter matches how normalize statements read the raw rows of the batch: by
// parameter ($1) in MERGE and UPSERT statements, and from the replays' DO block variable.
var rawBatchFilter = regexp.MustCompile(`\b(\w+\.)?_peerdb_batch_id\s*=\s*(\$1|_peerdb_apply\.batch_id)\b`)

// restrictToDDLSegment narrows a normalize statement to the raw rows of one DDL segment.
func restrictToDDLSegment(stmt string, segment int32) (string, error) {
	narrowed := rawBatchFilter.ReplaceAllStringFunc(stmt, func(filter string) string {
		alias := rawBatchFilter.FindStringSubmatch(filter)[1]
		return "(" + filter + " AND " + alias + ddl.SeqColumn + " = " + strconv.Itoa(int(segment)) + ")"
	})
	if narrowed == stmt {
		return "", fmt.Errorf("normalize statement does not read raw rows by batch: %s", stmt)
	}
	return narrowed, nil
}

// normalizeRecordsWithDDL is NormalizeRecords for mirrors that replicate DDL.
func (c *PostgresConnector) normalizeRecordsWithDDL(
	ctx context.Context, req *model.NormalizeRecordsRequest, normBatchID int64, gen *normalizeStmtGenerator,
) (ddl.NormalizeResult, error) {
	applier := c.ddlApplier()
	if err := applier.EnsureTables(ctx, getRawTableIdentifier(req.FlowJobName)); err != nil {
		return ddl.NormalizeResult{}, err
	}
	return applier.Normalize(ctx, &ddl.NormalizeRequest{
		CatalogSchemas:    req.TableNameSchemaMapping,
		FlowJobName:       req.FlowJobName,
		SoftDeleteColName: req.SoftDeleteColName,
		SyncedAtColName:   req.SyncedAtColName,
		TableMappings:     req.TableMappings,
		StartBatchID:      normBatchID + 1,
		EndBatchID:        req.SyncBatchID,
	}, &ddlNormalizer{c: c, req: req, gen: gen})
}
