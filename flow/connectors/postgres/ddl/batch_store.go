package ddl

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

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

// EnsureTables creates the tables replicated DDL needs, and the raw table's segment column.
func (c *Applier) EnsureTables(ctx context.Context, rawTable string) error {
	schema := common.QuoteIdentifier(c.metadataSchema)
	if _, err := c.conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
		mirror_job_name text NOT NULL, batch_id bigint NOT NULL, seq integer NOT NULL, lsn bigint NOT NULL,
		mirrored_tables jsonb NOT NULL, payload jsonb NOT NULL, PRIMARY KEY (mirror_job_name, batch_id, seq))`,
		schema, ddlLogTable)); err != nil {
		return fmt.Errorf("failed to create DDL log table: %w", err)
	}
	if _, err := c.conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
		mirror_job_name text NOT NULL, destination_table text NOT NULL, table_schema jsonb NOT NULL,
		PRIMARY KEY (mirror_job_name, destination_table))`, schema, ddlSchemaTable)); err != nil {
		return fmt.Errorf("failed to create DDL table schema table: %w", err)
	}
	if _, err := c.conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
		mirror_job_name text NOT NULL, batch_id bigint NOT NULL, merged_segments integer NOT NULL,
		applied_ddl integer NOT NULL, PRIMARY KEY (mirror_job_name, batch_id))`, schema, ddlProgressTable)); err != nil {
		return fmt.Errorf("failed to create DDL progress table: %w", err)
	}
	if _, err := c.conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s (
		mirror_job_name text NOT NULL, classid text NOT NULL, objid bigint NOT NULL, state jsonb NOT NULL,
		PRIMARY KEY (mirror_job_name, classid, objid))`, schema, ddlObjectStateTable)); err != nil {
		return fmt.Errorf("failed to create DDL object state table: %w", err)
	}
	// ALTER TABLE ... IF NOT EXISTS would still lock the raw table, so look first
	var hasColumn bool
	if err := c.conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute
		WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped)`,
		schema+"."+common.QuoteIdentifier(rawTable), SeqColumn).Scan(&hasColumn); err != nil {
		return fmt.Errorf("failed to check raw table for %s: %w", SeqColumn, err)
	}
	if !hasColumn {
		c.logger.Info("adding the DDL segment column to the raw table", slog.String("rawTable", rawTable))
		if _, err := c.conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS %s integer NOT NULL DEFAULT 0",
			schema, common.QuoteIdentifier(rawTable), SeqColumn)); err != nil {
			return fmt.Errorf("failed to add %s to raw table: %w", SeqColumn, err)
		}
	}
	return nil
}

// StoreBatch stores the DDLRecords of a batch, in the transaction that syncs its raw rows.
func (c *Applier) StoreBatch(ctx context.Context, tx pgx.Tx, flowJobName string, batchID int64, ddls []PendingDDL) error {
	for _, d := range ddls {
		mirrored, err := json.Marshal(d.MirroredTables)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.%s
			(mirror_job_name, batch_id, seq, lsn, mirrored_tables, payload) VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (mirror_job_name, batch_id, seq) DO UPDATE
			SET lsn = EXCLUDED.lsn, mirrored_tables = EXCLUDED.mirrored_tables, payload = EXCLUDED.payload`,
			common.QuoteIdentifier(c.metadataSchema), ddlLogTable),
			flowJobName, batchID, d.Seq, d.LSN, string(mirrored), d.Payload); err != nil {
			return fmt.Errorf("failed to store replicated DDL: %w", err)
		}
	}
	return nil
}
