package ddl

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// Applier applies replicated DDL on a Postgres destination.
//
// Sync stores each DDLRecord of a batch in peerdb_ddl_log, numbered in stream order, and stamps
// every raw row with the number of DDLRecords before it (_peerdb_ddl_seq). Normalize then merges
// a batch segment by segment and applies DDL k between segments k and k+1, all in the batch's
// transaction: rows before a DDL statement are merged with the schema before it, rows after it
// with the schema after it, and a retry repeats all of it or none.
//
// The schema each segment is merged with is kept in peerdb_ddl_table_schemas, written in the
// same transaction. The catalog's copy can be ahead of normalize (sync updates it) or behind it
// (it is updated after the commit), so it is only the starting point.
type Applier struct {
	conn           *pgx.Conn
	logger         log.Logger
	metadataSchema string
}

// NewApplier applies replicated DDL over conn, keeping its tables in metadataSchema.
func NewApplier(conn *pgx.Conn, logger log.Logger, metadataSchema string) *Applier {
	return &Applier{conn: conn, logger: logger, metadataSchema: metadataSchema}
}

const (
	ddlLogTable    = "peerdb_ddl_log"
	ddlSchemaTable = "peerdb_ddl_table_schemas"
	// how far a batch got before a commit point, see normalizeBatch
	ddlProgressTable = "peerdb_ddl_progress"
	// the last state applied of each source relation and type, see objectStates
	ddlObjectStateTable = "peerdb_ddl_object_state"
	// SeqColumn is the raw table column numbering the DDL segment of each row
	SeqColumn = "_peerdb_ddl_seq"
)

// PendingDDL is a DDLRecord of a batch being synced.
type PendingDDL struct {
	MirroredTables map[uint32]string
	Payload        string
	LSN            int64
	Seq            int32
}

// EnsureTables creates the tables replicated DDL needs, and the raw table's segment column, in the
// transaction that creates the raw table.
func (c *Applier) EnsureTables(ctx context.Context, tx pgx.Tx, rawTable string) error {
	schema := common.QuoteIdentifier(c.metadataSchema)
	for _, create := range []struct{ table, columns string }{
		{ddlLogTable, `mirror_job_name text NOT NULL, batch_id bigint NOT NULL, seq integer NOT NULL, lsn bigint NOT NULL,
			mirrored_tables jsonb NOT NULL, payload jsonb NOT NULL, PRIMARY KEY (mirror_job_name, batch_id, seq)`},
		{ddlSchemaTable, `mirror_job_name text NOT NULL, destination_table text NOT NULL, table_schema jsonb NOT NULL,
			PRIMARY KEY (mirror_job_name, destination_table)`},
		{ddlProgressTable, `mirror_job_name text NOT NULL, batch_id bigint NOT NULL, merged_segments integer NOT NULL,
			applied_ddl integer NOT NULL, PRIMARY KEY (mirror_job_name, batch_id)`},
		{ddlObjectStateTable, `mirror_job_name text NOT NULL, classid text NOT NULL, objid bigint NOT NULL, state jsonb NOT NULL,
			PRIMARY KEY (mirror_job_name, classid, objid)`},
	} {
		if _, err := tx.Exec(ctx, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s (%s)", schema, create.table, create.columns)); err != nil {
			return fmt.Errorf("failed to create %s: %w", create.table, err)
		}
	}
	// ALTER TABLE ... IF NOT EXISTS would still lock the raw table, so look first
	var hasColumn bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute
		WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped)`,
		schema+"."+common.QuoteIdentifier(rawTable), SeqColumn).Scan(&hasColumn); err != nil {
		return fmt.Errorf("failed to check raw table for %s: %w", SeqColumn, err)
	}
	if !hasColumn {
		if _, err := tx.Exec(ctx, fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN %s integer NOT NULL DEFAULT 0",
			schema, common.QuoteIdentifier(rawTable), SeqColumn)); err != nil {
			return fmt.Errorf("failed to add %s to raw table: %w", SeqColumn, err)
		}
	}
	return nil
}

// StoreBatch stores the DDLRecords of a batch, in the transaction that syncs its raw rows. A sync
// that is retried replaces what an earlier attempt stored for the batch.
func (c *Applier) StoreBatch(ctx context.Context, tx pgx.Tx, flowJobName string, batchID int64, ddls []PendingDDL) error {
	seqs := make([]int32, 0, len(ddls))
	lsns := make([]int64, 0, len(ddls))
	mirrored := make([]string, 0, len(ddls))
	payloads := make([]string, 0, len(ddls))
	for _, d := range ddls {
		tables, err := json.Marshal(d.MirroredTables)
		if err != nil {
			return fmt.Errorf("failed to encode the mirrored tables of DDL at LSN %d: %w", d.LSN, err)
		}
		seqs, lsns = append(seqs, d.Seq), append(lsns, d.LSN)
		mirrored, payloads = append(mirrored, string(tables)), append(payloads, d.Payload)
	}
	schema := common.QuoteIdentifier(c.metadataSchema)
	if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s.%s WHERE mirror_job_name = $1 AND batch_id = $2", schema, ddlLogTable),
		flowJobName, batchID); err != nil {
		return fmt.Errorf("failed to clear replicated DDL of batch %d: %w", batchID, err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.%s (mirror_job_name, batch_id, seq, lsn, mirrored_tables, payload)
		SELECT $1, $2, seq, lsn, mirrored::jsonb, payload::jsonb
		FROM unnest($3::integer[], $4::bigint[], $5::text[], $6::text[]) AS d(seq, lsn, mirrored, payload)`, schema, ddlLogTable),
		flowJobName, batchID, seqs, lsns, mirrored, payloads); err != nil {
		return fmt.Errorf("failed to store replicated DDL of batch %d: %w", batchID, err)
	}
	return nil
}

// DropMirror deletes what replicated DDL stored for a mirror, in the transaction that drops its
// raw table, so a mirror created again under its name starts from its own baseline.
func (c *Applier) DropMirror(ctx context.Context, tx pgx.Tx, flowJobName string) error {
	rows, err := tx.Query(ctx, `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = ANY($2)`,
		c.metadataSchema, []string{ddlLogTable, ddlSchemaTable, ddlProgressTable, ddlObjectStateTable})
	if err != nil {
		return fmt.Errorf("failed to look up the DDL tables: %w", err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("failed to look up the DDL tables: %w", err)
	}
	for _, table := range tables {
		if _, err := tx.Exec(ctx, fmt.Sprintf("DELETE FROM %s.%s WHERE mirror_job_name = $1",
			common.QuoteIdentifier(c.metadataSchema), table), flowJobName); err != nil {
			return fmt.Errorf("failed to delete the mirror's rows from %s: %w", table, err)
		}
	}
	return nil
}
