package ddl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/log"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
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
	// statements run and skipped by guards, since the Applier was created
	applied int64
	skipped int64
}

// NewApplier applies replicated DDL over conn, keeping its tables in metadataSchema.
func NewApplier(conn *pgx.Conn, logger log.Logger, metadataSchema string) *Applier {
	return &Applier{conn: conn, logger: logger, metadataSchema: metadataSchema}
}

const (
	ddlLogTable    = "peerdb_ddl_log"
	ddlSchemaTable = "peerdb_ddl_table_schemas"
	// how far a batch got before a commit point, see normalizeBatchWithDDL
	ddlProgressTable = "peerdb_ddl_progress"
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

type batchDDL struct {
	msg      *Message
	mirrored map[uint32]string
	lsn      int64
	seq      int32
}

func (c *Applier) loadBatchDDL(ctx context.Context, flowJobName string, batchID int64) ([]batchDDL, error) {
	rows, err := c.conn.Query(ctx, fmt.Sprintf(`SELECT seq, lsn, mirrored_tables, payload FROM %s.%s
		WHERE mirror_job_name = $1 AND batch_id = $2 ORDER BY seq`, common.QuoteIdentifier(c.metadataSchema), ddlLogTable),
		flowJobName, batchID)
	if err != nil {
		return nil, fmt.Errorf("failed to load replicated DDL of batch %d: %w", batchID, err)
	}
	var result []batchDDL
	var seq int32
	var lsn int64
	var mirroredJSON, payload []byte
	if _, err := pgx.ForEachRow(rows, []any{&seq, &lsn, &mirroredJSON, &payload}, func() error {
		msg, err := DecodePayload(payload)
		if err != nil {
			return err
		}
		var mirrored map[uint32]string
		if err := json.Unmarshal(mirroredJSON, &mirrored); err != nil {
			return err
		}
		if int(seq) != len(result) {
			return fmt.Errorf("replicated DDL of batch %d is missing statement %d", batchID, len(result))
		}
		result = append(result, batchDDL{seq: seq, lsn: lsn, mirrored: mirrored, msg: msg})
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to read replicated DDL of batch %d: %w", batchID, err)
	}
	return result, nil
}

// loadDDLTableSchemas returns the schemas normalize must merge with, by destination table: the
// catalog's, replaced by the ones replicated DDL has changed.
func (c *Applier) loadDDLTableSchemas(
	ctx context.Context, flowJobName string, catalog map[string]*protos.TableSchema,
) (map[string]*protos.TableSchema, error) {
	schemas := make(map[string]*protos.TableSchema, len(catalog))
	for name, schema := range catalog {
		schemas[name] = schema
	}
	rows, err := c.conn.Query(ctx, fmt.Sprintf(`SELECT destination_table, table_schema FROM %s.%s
		WHERE mirror_job_name = $1`, common.QuoteIdentifier(c.metadataSchema), ddlSchemaTable), flowJobName)
	if err != nil {
		return nil, fmt.Errorf("failed to load table schemas changed by replicated DDL: %w", err)
	}
	var table string
	var schemaJSON []byte
	if _, err := pgx.ForEachRow(rows, []any{&table, &schemaJSON}, func() error {
		if _, ok := catalog[table]; !ok {
			return nil // no longer in the mirror
		}
		schema := &protos.TableSchema{}
		if err := protojson.Unmarshal(schemaJSON, schema); err != nil {
			return err
		}
		schemas[table] = schema
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to read table schemas changed by replicated DDL: %w", err)
	}
	return schemas, nil
}

func (c *Applier) storeDDLTableSchema(
	ctx context.Context, tx pgx.Tx, flowJobName string, table string, schema *protos.TableSchema,
) error {
	schemaJSON, err := protojson.Marshal(schema)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.%s (mirror_job_name, destination_table, table_schema)
		VALUES ($1, $2, $3) ON CONFLICT (mirror_job_name, destination_table) DO UPDATE SET table_schema = EXCLUDED.table_schema`,
		common.QuoteIdentifier(c.metadataSchema), ddlSchemaTable), flowJobName, table, string(schemaJSON)); err != nil {
		return fmt.Errorf("failed to store table schema changed by replicated DDL: %w", err)
	}
	return nil
}

// ddlResolver maps the mirrored source relids of one message to their destinations.
type ddlResolver map[OID]Target

func (r ddlResolver) Target(sourceOID OID) (Target, bool) {
	t, ok := r[sourceOID]
	return t, ok
}

type ddlTarget struct {
	target      Target
	destination string // destination table identifier as in the table mappings
}

func newDDLTargets(req *NormalizeRequest, mirrored map[uint32]string) (ddlResolver, map[OID]ddlTarget, error) {
	resolver := make(ddlResolver, len(mirrored))
	targets := make(map[OID]ddlTarget, len(mirrored))
	reserved := make(map[string]struct{}, 2)
	for _, col := range []string{req.SoftDeleteColName, req.SyncedAtColName} {
		if col != "" {
			reserved[col] = struct{}{}
		}
	}
	for oid, sourceTable := range mirrored {
		idx := slices.IndexFunc(req.TableMappings, func(tm *protos.TableMapping) bool {
			return tm.SourceTableIdentifier == sourceTable
		})
		if idx < 0 {
			continue // removed from the mirror since
		}
		mapping := req.TableMappings[idx]
		dst, err := common.ParseTableIdentifier(mapping.DestinationTableIdentifier)
		if err != nil {
			return nil, nil, err
		}
		excluded := make(map[string]struct{}, len(mapping.Exclude))
		for _, col := range mapping.Exclude {
			excluded[col] = struct{}{}
		}
		target := Target{DestinationTable: dst.String(), ExcludedColumns: excluded, ReservedColumns: reserved}
		resolver[OID(oid)] = target
		targets[OID(oid)] = ddlTarget{target: target, destination: mapping.DestinationTableIdentifier}
	}
	return resolver, targets, nil
}

// DeriveTableSchema is the schema normalize merges a table's rows with after a DDL statement:
// the replicated columns of the table's new state, in the PG type system.
func DeriveTableSchema(base *protos.TableSchema, post *TableState, target Target) *protos.TableSchema {
	schema := proto.CloneOf(base)
	schema.Columns = make([]*protos.FieldDescription, 0, len(post.Columns))
	names := make([]string, 0, len(post.Columns))
	for _, col := range post.Columns {
		if col.Generated != nil {
			continue // computed by the destination, never decoded from the source
		}
		if _, ok := target.ExcludedColumns[col.Name]; ok {
			continue
		}
		schema.Columns = append(schema.Columns, &protos.FieldDescription{
			Name:         col.Name,
			Type:         col.Type, // format_type, schema-qualified where needed
			TypeModifier: -1,
			Nullable:     !col.NotNull,
		})
		names = append(names, col.Name)
	}
	var pkey []string
	for _, idx := range post.Indexes {
		if idx.Primary {
			pkey = idx.KeyColumns
		}
	}
	schema.IsReplicaIdentityFull = post.ReplicaIdentity == "f"
	if len(pkey) == 0 && schema.IsReplicaIdentityFull {
		pkey = names
	}
	if len(pkey) > 0 {
		schema.PrimaryKeyColumns = pkey
	}
	schema.System = protos.TypeSystem_PG
	return schema
}

// destinationExists evaluates a statement guard against the destination.
func destinationExists(ctx context.Context, tx pgx.Tx, ref *ObjectRef) (bool, error) {
	var query string
	switch ref.Kind {
	case KindType:
		query = `SELECT to_regtype($1) IS NOT NULL`
	case KindFunction:
		query = `SELECT to_regprocedure($1) IS NOT NULL`
	case KindRelation:
		query = `SELECT to_regclass($1) IS NOT NULL`
	case KindSchema:
		query = `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = $1)`
	case KindExtension:
		query = `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = $1)`
	default:
		return false, fmt.Errorf("unknown object kind %q", ref.Kind)
	}
	var exists bool
	if err := tx.QueryRow(ctx, query, ref.Name).Scan(&exists); err != nil {
		return false, fmt.Errorf("failed to check whether %s %s exists on the destination: %w", ref.Kind, ref.Name, err)
	}
	return exists, nil
}

// applyDDLStatement runs one planned statement if its guards allow it. It returns a notice
// instead when a required role is missing.
func (c *Applier) applyDDLStatement(
	ctx context.Context, tx pgx.Tx, stmt Statement,
) (*exceptions.DDLReplicationError, error) {
	skip := func(reason string) {
		c.skipped++
		c.logger.Debug("skipping replicated DDL statement", slog.String("statement", stmt.SQL), slog.String("reason", reason))
	}
	if stmt.OnlyIfExists != nil {
		exists, err := destinationExists(ctx, tx, stmt.OnlyIfExists)
		if err != nil {
			return nil, err
		} else if !exists {
			skip(string(stmt.OnlyIfExists.Kind) + " " + stmt.OnlyIfExists.Name + " does not exist")
			return nil, nil
		}
	}
	for i := range stmt.OnlyIfAllExist {
		exists, err := destinationExists(ctx, tx, &stmt.OnlyIfAllExist[i])
		if err != nil {
			return nil, err
		} else if !exists {
			skip(string(stmt.OnlyIfAllExist[i].Kind) + " " + stmt.OnlyIfAllExist[i].Name + " does not exist")
			return nil, nil
		}
	}
	if stmt.OnlyIfMissing != nil {
		exists, err := destinationExists(ctx, tx, stmt.OnlyIfMissing)
		if err != nil {
			return nil, err
		} else if exists {
			skip(string(stmt.OnlyIfMissing.Kind) + " " + stmt.OnlyIfMissing.Name + " already exists")
			return nil, nil
		}
	}
	if len(stmt.RequiresRoles) > 0 {
		var missing []string
		if err := tx.QueryRow(ctx, `SELECT COALESCE(array_agg(r), '{}') FROM unnest($1::text[]) r
			WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r)`, stmt.RequiresRoles).Scan(&missing); err != nil {
			return nil, fmt.Errorf("failed to check destination roles: %w", err)
		}
		if len(missing) > 0 {
			c.skipped++
			return exceptions.NewDDLReplicationError("", fmt.Sprintf(
				"skipped %q because these roles do not exist on the destination: %s",
				stmt.SQL, strings.Join(missing, ", ")), false), nil
		}
	}
	c.logger.Info("applying replicated DDL", slog.String("statement", stmt.SQL))
	if _, err := tx.Exec(ctx, stmt.SQL); err != nil {
		c.logger.Error("failed to apply replicated DDL", slog.String("statement", stmt.SQL), slog.Any("error", err))
		return nil, exceptions.NewDDLReplicationError("", fmt.Sprintf("failed to apply %q: %v", stmt.SQL, err), true)
	}
	c.applied++
	return nil, nil
}

// checkDestinationColumns verifies, before a DDL statement is applied, that the destination
// table has the columns the source table had before it. A difference means the destination
// drifted (or DDL was missed), and applying more DDL on top could lose data.
func checkDestinationColumns(ctx context.Context, tx pgx.Tx, pre *TableState, target Target) error {
	var columns []string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(array_agg(attname::text), '{}') FROM pg_attribute
		WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped`, target.DestinationTable).Scan(&columns); err != nil {
		return fmt.Errorf("failed to read destination columns of %s: %w", target.DestinationTable, err)
	}
	if len(columns) == 0 {
		return exceptions.NewDDLReplicationError(pre.QName,
			fmt.Sprintf("destination table %s does not exist", target.DestinationTable), true)
	}
	var missing []string
	for _, col := range pre.Columns {
		if _, excluded := target.ExcludedColumns[col.Name]; excluded {
			continue
		}
		if !slices.Contains(columns, col.Name) {
			missing = append(missing, col.Name)
		}
	}
	if len(missing) > 0 {
		return exceptions.NewDDLReplicationError(pre.QName, fmt.Sprintf(
			"destination table %s is missing columns %s that the source had before this DDL; it has drifted from the source",
			target.DestinationTable, strings.Join(missing, ", ")), true)
	}
	return nil
}

// NormalizeRequest is what Normalize needs from NormalizeRecords.
type NormalizeRequest struct {
	// CatalogSchemas are the catalog's destination table schemas, the starting point before
	// replicated DDL changed any.
	CatalogSchemas    map[string]*protos.TableSchema
	FlowJobName       string
	SoftDeleteColName string
	SyncedAtColName   string
	TableMappings     []*protos.TableMapping
	// batches StartBatchID to EndBatchID, inclusive
	StartBatchID int64
	EndBatchID   int64
}

// Normalizer is what normalize provides to Normalize, which applies replicated DDL between the
// DDL segments of each batch.
type Normalizer interface {
	// PrepareBatch is called once per batch, before its first segment is merged.
	PrepareBatch(ctx context.Context, batchID int64) error
	// MergeSegment merges, in tx, the raw rows of one DDL segment of a batch into every
	// destination table, with these schemas.
	MergeSegment(ctx context.Context, tx pgx.Tx, batchID int64, segment int32, schemas map[string]*protos.TableSchema) (int, error)
	// SchemasChanged is called, in tx, after replicated DDL changed these destination tables.
	SchemasChanged(ctx context.Context, tx pgx.Tx, tables []string) error
	// FinishBatch records, in tx, that the batch is normalized.
	FinishBatch(ctx context.Context, tx pgx.Tx, batchID int64) error
}

// NormalizeResult is what Normalize did.
type NormalizeResult struct {
	// Notices need an operator, but did not block replication.
	Notices []error
	Rows    int
	// replicated DDL statements run, and skipped by their guards
	Applied int64
	Skipped int64
}

// Normalize normalizes batches that may contain replicated DDL.
func (c *Applier) Normalize(ctx context.Context, req *NormalizeRequest, n Normalizer) (NormalizeResult, error) {
	rows, notices, err := c.normalize(ctx, req, n)
	return NormalizeResult{Notices: notices, Rows: rows, Applied: c.applied, Skipped: c.skipped}, err
}

func (c *Applier) normalize(ctx context.Context, req *NormalizeRequest, n Normalizer) (int, []error, error) {
	totalRows := 0
	var notices []error
	for batchID := req.StartBatchID; batchID <= req.EndBatchID; batchID++ {
		schemas, err := c.loadDDLTableSchemas(ctx, req.FlowJobName, req.CatalogSchemas)
		if err != nil {
			return 0, nil, err
		}
		ddls, err := c.loadBatchDDL(ctx, req.FlowJobName, batchID)
		if err != nil {
			return 0, nil, err
		}
		if err := n.PrepareBatch(ctx, batchID); err != nil {
			return 0, nil, err
		}

		plans := make([]Plan, len(ddls))
		targets := make([]map[OID]ddlTarget, len(ddls))
		for i, d := range ddls {
			if d.msg.Error != "" {
				return 0, nil, exceptions.NewDDLReplicationError("", fmt.Sprintf(
					"the source could not capture a %s statement (%s: %s); fix the cause, then resync the affected tables. Query: %s",
					d.msg.Tag, d.msg.SQLState, d.msg.Error, d.msg.Query), true)
			}
			var resolver ddlResolver
			if resolver, targets[i], err = newDDLTargets(req, d.mirrored); err != nil {
				return 0, nil, err
			}
			if plans[i], err = PlanMessage(d.msg, resolver); err != nil {
				return 0, nil, exceptions.NewDDLReplicationError("", fmt.Sprintf("failed to plan %s: %v", d.msg.Tag, err), true)
			}
		}

		appliedBefore, skippedBefore := c.applied, c.skipped
		rows, batchNotices, err := c.normalizeBatch(ctx, req, batchID, n, ddls, plans, targets, schemas)
		if err != nil {
			return 0, nil, err
		}
		totalRows += rows
		notices = append(notices, batchNotices...)
		if len(ddls) > 0 {
			c.logger.Info("normalize: committed batch with replicated DDL to destination",
				slog.Int64("batchID", batchID), slog.Int("ddlMessages", len(ddls)), slog.Int("rowsAffected", rows),
				slog.Int64("statementsApplied", c.applied-appliedBefore), slog.Int64("statementsSkipped", c.skipped-skippedBefore),
				slog.Int("notices", len(batchNotices)))
		}
		c.updateCatalogSchemas(ctx, req.FlowJobName, targets, schemas)
	}
	return totalRows, notices, nil
}

// updateCatalogSchemas copies the schemas replicated DDL changed to the catalog, which the UI,
// resync and the next pull read. peerdb_ddl_table_schemas stays the authority for normalize, so
// a failure here is only logged; the next batch with DDL on the table repeats it.
func (c *Applier) updateCatalogSchemas(
	ctx context.Context, flowJobName string, targets []map[OID]ddlTarget, schemas map[string]*protos.TableSchema,
) {
	var tables []string
	for _, byOID := range targets {
		for _, t := range byOID {
			if _, ok := schemas[t.destination]; ok && !slices.Contains(tables, t.destination) {
				tables = append(tables, t.destination)
			}
		}
	}
	if len(tables) == 0 {
		return
	}
	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	if err == nil {
		// with replicated DDL, pull emits no schema deltas, so normalize is the only writer of
		// these tables' schemas and can write them whole
		err = internal.ReadModifyWriteTableSchemasToCatalog(ctx, catalogPool, c.logger, flowJobName, tables,
			func(current map[string]*protos.TableSchema) (map[string]*protos.TableSchema, error) {
				for _, table := range tables {
					if _, ok := current[table]; ok {
						current[table] = schemas[table]
					}
				}
				return current, nil
			})
	}
	if err != nil {
		c.logger.Warn("failed to update catalog schemas after replicated DDL", slog.Any("error", err))
	}
}

// beginTx starts a transaction for merging rows and applying replicated DDL.
func (c *Applier) beginTx(ctx context.Context) (pgx.Tx, error) {
	tx, err := c.conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("error starting transaction for normalizing records: %w", err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role = 'replica'"); err != nil {
		shared.RollbackTx(tx, c.logger)
		return nil, fmt.Errorf("failed to set session_replication_role to replica: %w", err)
	}
	// event triggers enabled ALWAYS (as DDL capture's are) still fire under the replica role
	if _, err := tx.Exec(ctx, "SET LOCAL "+SkipCaptureSetting+" = 'on'"); err != nil {
		shared.RollbackTx(tx, c.logger)
		return nil, fmt.Errorf("failed to disable DDL capture for replicated DDL: %w", err)
	}
	return tx, nil
}

// progress is how far a batch got before a commit point: segments [0, merged) are merged and
// DDL statements [0, applied) are applied.
type progress struct {
	merged  int32
	applied int32
}

func (c *Applier) loadProgress(ctx context.Context, flowJobName string, batchID int64) (progress, error) {
	var p progress
	err := c.conn.QueryRow(ctx, fmt.Sprintf(`SELECT merged_segments, applied_ddl FROM %s.%s
		WHERE mirror_job_name = $1 AND batch_id = $2`, common.QuoteIdentifier(c.metadataSchema), ddlProgressTable),
		flowJobName, batchID).Scan(&p.merged, &p.applied)
	if errors.Is(err, pgx.ErrNoRows) {
		return progress{}, nil
	}
	return p, err
}

func (c *Applier) storeProgress(ctx context.Context, tx pgx.Tx, flowJobName string, batchID int64, p progress) error {
	_, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.%s (mirror_job_name, batch_id, merged_segments, applied_ddl)
		VALUES ($1, $2, $3, $4) ON CONFLICT (mirror_job_name, batch_id)
		DO UPDATE SET merged_segments = EXCLUDED.merged_segments, applied_ddl = EXCLUDED.applied_ddl`,
		common.QuoteIdentifier(c.metadataSchema), ddlProgressTable), flowJobName, batchID, p.merged, p.applied)
	if err != nil {
		return fmt.Errorf("failed to record replicated DDL progress: %w", err)
	}
	return nil
}

// normalizeBatch merges a batch's segments and applies the DDL between them, normally in one
// transaction. A DDL statement with Hoist statements (ALTER TYPE ... ADD VALUE, whose value
// cannot be used in the transaction that added it) is a commit point: the work so far commits
// with a progress record, the hoisted statements commit in their own transaction, and the batch
// goes on in a new one. A retry skips what the progress record says was committed; hoisted
// statements are idempotent and may run again.
func (c *Applier) normalizeBatch(
	ctx context.Context,
	req *NormalizeRequest,
	batchID int64,
	n Normalizer,
	ddls []batchDDL,
	plans []Plan,
	targets []map[OID]ddlTarget,
	schemas map[string]*protos.TableSchema,
) (int, []error, error) {
	done, err := c.loadProgress(ctx, req.FlowJobName, batchID)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to load replicated DDL progress: %w", err)
	}
	tx, err := c.beginTx(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer func() { shared.RollbackTx(tx, c.logger) }()

	totalRows := 0
	var notices []error
	for segment := range len(ddls) + 1 {
		seg := int32(segment)
		if seg >= done.merged {
			rows, err := n.MergeSegment(ctx, tx, batchID, seg, schemas)
			if err != nil {
				return 0, nil, err
			}
			totalRows += rows
		}
		if segment == len(ddls) {
			break
		}
		if seg < done.applied {
			continue // committed by an earlier attempt, and so are its schema changes
		}

		d, plan := ddls[segment], plans[segment]
		var hoisted []Statement
		for _, stmt := range plan.Statements {
			if stmt.Hoist {
				hoisted = append(hoisted, stmt)
			}
		}
		if len(hoisted) > 0 {
			if err := c.storeProgress(ctx, tx, req.FlowJobName, batchID, progress{merged: seg + 1, applied: seg}); err != nil {
				return 0, nil, err
			}
			if err := tx.Commit(ctx); err != nil {
				return 0, nil, fmt.Errorf("failed to commit normalize transaction before replicated DDL: %w", err)
			}
			if tx, err = c.beginTx(ctx); err != nil {
				return 0, nil, err
			}
			for _, stmt := range hoisted {
				if _, err := c.applyDDLStatement(ctx, tx, stmt); err != nil {
					return 0, nil, fmt.Errorf("replicated DDL at LSN %d (%s): %w", d.lsn, d.msg.Tag, err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				return 0, nil, fmt.Errorf("failed to commit replicated DDL: %w", err)
			}
			if tx, err = c.beginTx(ctx); err != nil {
				return 0, nil, err
			}
		}

		for _, change := range d.msg.Tables {
			t, ok := targets[segment][change.OID]
			if !ok || change.Pre == nil || change.Post == nil {
				continue
			}
			if err := checkDestinationColumns(ctx, tx, change.Pre, t.target); err != nil {
				return 0, nil, err
			}
		}
		for _, stmt := range plan.Statements {
			if stmt.Hoist {
				continue
			}
			notice, err := c.applyDDLStatement(ctx, tx, stmt)
			if err != nil {
				return 0, nil, fmt.Errorf("replicated DDL at LSN %d (%s): %w", d.lsn, d.msg.Tag, err)
			}
			if notice != nil {
				notices = append(notices, notice)
			}
		}
		for _, notice := range plan.Notices {
			if notice.Page {
				c.logger.Warn("replicated DDL needs an operator", slog.String("object", notice.Object),
					slog.String("message", notice.Message))
				notices = append(notices, exceptions.NewDDLReplicationError(notice.Object, notice.Message, false))
			} else {
				c.logger.Info("replicated DDL notice", slog.String("object", notice.Object), slog.String("message", notice.Message))
			}
		}
		changed := make([]string, 0, len(d.msg.Tables))
		for _, change := range d.msg.Tables {
			t, ok := targets[segment][change.OID]
			if !ok || change.Post == nil {
				continue
			}
			base, ok := schemas[t.destination]
			if !ok {
				continue
			}
			schema := DeriveTableSchema(base, change.Post, t.target)
			schemas[t.destination] = schema
			if err := c.storeDDLTableSchema(ctx, tx, req.FlowJobName, t.destination, schema); err != nil {
				return 0, nil, err
			}
			changed = append(changed, t.destination)
		}
		if len(changed) > 0 {
			if err := n.SchemasChanged(ctx, tx, changed); err != nil {
				return 0, nil, err
			}
		}
	}

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s.%s WHERE mirror_job_name = $1 AND batch_id = $2`,
		common.QuoteIdentifier(c.metadataSchema), ddlProgressTable), req.FlowJobName, batchID); err != nil {
		return 0, nil, fmt.Errorf("failed to clear replicated DDL progress: %w", err)
	}
	if err := n.FinishBatch(ctx, tx, batchID); err != nil {
		return 0, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, nil, fmt.Errorf("failed to commit normalize transaction: %w", err)
	}
	return totalRows, notices, nil
}
