package ddl

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

type ddlTarget struct {
	destination string // destination table identifier as in the table mappings
	target      Target
}

// mappingsBySourceOID returns the table mappings by the source relid their destination table's
// schema records. A table renamed on the source keeps its mapping, under its former name, so the
// stored state's name cannot find it.
func mappingsBySourceOID(
	mappings []*protos.TableMapping, schemas map[string]*protos.TableSchema,
) (map[OID]*protos.TableMapping, error) {
	byOID := make(map[OID]*protos.TableMapping, len(mappings))
	for _, tm := range mappings {
		schema, ok := schemas[tm.DestinationTableIdentifier]
		if !ok {
			continue // nothing of it is merged either
		}
		if schema.TableOid == 0 {
			return nil, exceptions.NewDDLReplicationError(tm.SourceTableIdentifier, fmt.Sprintf(
				"the table schema of %s does not record the source table's OID; resync the mirror", tm.DestinationTableIdentifier),
				nil, true)
		}
		byOID[OID(schema.TableOid)] = tm
	}
	return byOID, nil
}

// withStoredTables adds to the mirrored relids the puller saw in a message the tables that only the
// stored state connects to it: a DROP INDEX names no table, and its table change is made from the
// stored state of the table the index was on; DDL on a partition concerns the mirrored table it
// descends from.
func withStoredTables(
	mirrored map[uint32]string, msg *Message, ancestors []*TableState, byOID map[OID]*protos.TableMapping,
) map[uint32]string {
	all := maps.Clone(mirrored)
	if all == nil {
		all = make(map[uint32]string)
	}
	add := func(oid OID) {
		if tm, ok := byOID[oid]; ok {
			if _, seen := all[uint32(oid)]; !seen {
				all[uint32(oid)] = tm.SourceTableIdentifier
			}
		}
	}
	for i := range msg.Tables {
		add(msg.Tables[i].OID)
	}
	for _, state := range ancestors {
		add(state.OID)
	}
	return all
}

// storedAncestors returns the stored states of the parents, at any depth, of the message's
// relations that the message does not describe.
func storedAncestors(msg *Message, states objectStates) ([]*TableState, error) {
	seen := make(map[OID]bool, len(msg.Tables))
	for _, tc := range msg.Tables {
		seen[tc.OID] = true
	}
	var queue []RelRef
	for _, tc := range msg.Tables {
		for _, state := range []*TableState{tc.Pre, tc.Post} {
			if state != nil {
				queue = append(queue, state.Parents...)
			}
		}
	}
	var out []*TableState
	for len(queue) > 0 {
		ref := queue[0]
		queue = queue[1:]
		if seen[ref.OID] {
			continue
		}
		seen[ref.OID] = true
		state, err := getState[TableState](states, classRelation, ref.OID)
		if err != nil {
			return nil, err
		}
		if state != nil {
			out = append(out, state)
			queue = append(queue, state.Parents...)
		}
	}
	return out, nil
}

func newDDLTargets(req *NormalizeRequest, mirrored map[uint32]string) (map[OID]Target, map[OID]ddlTarget, error) {
	planTargets := make(map[OID]Target, len(mirrored))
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
		target := Target{Destination: *dst, ExcludedColumns: excluded, ReservedColumns: reserved}
		planTargets[OID(oid)] = target
		targets[OID(oid)] = ddlTarget{target: target, destination: mapping.DestinationTableIdentifier}
	}
	return planTargets, targets, nil
}

// DeriveTableSchema is the schema normalize merges a table's rows with after a DDL statement:
// the replicated columns of the table's new state, in the PG type system.
func DeriveTableSchema(base *protos.TableSchema, post *TableState, target Target) *protos.TableSchema {
	schema := proto.CloneOf(base)
	schema.Columns = make([]*protos.FieldDescription, 0, len(post.Columns))
	names := make([]string, 0, len(post.Columns))
	for i := range post.Columns {
		col := &post.Columns[i]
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
	// The columns that identify a row in the source's WAL, picked as schema discovery picks them
	// (getUniqueColumns in the connector): the replica identity index's, else the primary key's, else
	// every column under REPLICA IDENTITY FULL. Without a replica identity (NOTHING, or its index or
	// the primary key dropped), the source refuses updates and deletes, so the key only matches
	// inserts: the primary key if there is one, else the stored key.
	var key []string
	for _, idx := range post.Indexes {
		if post.ReplicaIdentity == "i" && idx.ReplicaIdentity || post.ReplicaIdentity != "i" && idx.Primary {
			key = idx.KeyColumns
		}
	}
	schema.IsReplicaIdentityFull = post.ReplicaIdentity == "f"
	if len(key) == 0 && schema.IsReplicaIdentityFull {
		key = names
	}
	if len(key) > 0 {
		schema.PrimaryKeyColumns = key
	}
	schema.System = protos.TypeSystem_PG
	return schema
}

// guardQueries check whether a guarded object exists on the destination. Objects inside a
// relation or type take the parent's name as $1 and their own as $2 (see plan.go).
var guardQueries = map[ObjectKind]string{
	KindType:      `SELECT to_regtype($1) IS NOT NULL`,
	KindFunction:  `SELECT to_regprocedure($1) IS NOT NULL`,
	KindRelation:  `SELECT to_regclass($1) IS NOT NULL`,
	KindIndex:     `SELECT to_regclass($1) IS NOT NULL`,
	KindSchema:    `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = $1)`,
	KindExtension: `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = $1)`,
	KindColumn: `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = $2
		AND attnum > 0 AND NOT attisdropped)`,
	KindIdentity: `SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = $2
		AND attnum > 0 AND NOT attisdropped AND attidentity <> '')`,
	KindConstraint: `SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass($1) AND conname = $2)`,
	KindTrigger: `SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = $2
		AND NOT tgisinternal)`,
	KindPolicy:           `SELECT EXISTS(SELECT 1 FROM pg_policy WHERE polrelid = to_regclass($1) AND polname = $2)`,
	KindEnumLabel:        `SELECT EXISTS(SELECT 1 FROM pg_enum WHERE enumtypid = to_regtype($1) AND enumlabel = $2)`,
	KindDomainConstraint: `SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE contypid = to_regtype($1) AND conname = $2)`,
	KindPartition: `SELECT EXISTS(SELECT 1 FROM pg_inherits WHERE inhparent = to_regclass($1)
		AND inhrelid = to_regclass($2))`,
}

// destinationExists evaluates a statement guard against the destination.
func destinationExists(ctx context.Context, tx pgx.Tx, ref *ObjectRef) (bool, error) {
	query, ok := guardQueries[ref.Kind]
	if !ok {
		return false, fmt.Errorf("unknown object kind %q", ref.Kind)
	}
	var exists bool
	var err error
	if ref.Parent != "" {
		err = tx.QueryRow(ctx, query, ref.Parent, ref.Name).Scan(&exists)
	} else {
		err = tx.QueryRow(ctx, query, ref.Name).Scan(&exists)
	}
	if err != nil {
		return false, fmt.Errorf("failed to check whether %s exists on the destination: %w", describeRef(ref), err)
	}
	return exists, nil
}

func describeRef(ref *ObjectRef) string {
	if ref.Parent != "" {
		return fmt.Sprintf("%s %q on %s", ref.Kind, ref.Name, ref.Parent)
	}
	return fmt.Sprintf("%s %s", ref.Kind, ref.Name)
}

// applyDDLStatement runs one planned statement unless its guards skip it. It returns a notice
// instead when a required role is missing.
func (c *Applier) applyDDLStatement(
	ctx context.Context, tx pgx.Tx, stmt Statement,
) (bool, *exceptions.DDLReplicationError, error) {
	type guard struct {
		ref        *ObjectRef
		wantExists bool
	}
	guards := make([]guard, 0, len(stmt.OnlyIfAllExist)+2)
	if stmt.OnlyIfExists != nil {
		guards = append(guards, guard{ref: stmt.OnlyIfExists, wantExists: true})
	}
	for i := range stmt.OnlyIfAllExist {
		guards = append(guards, guard{ref: &stmt.OnlyIfAllExist[i], wantExists: true})
	}
	if stmt.OnlyIfMissing != nil {
		guards = append(guards, guard{ref: stmt.OnlyIfMissing, wantExists: false})
	}
	for _, g := range guards {
		exists, err := destinationExists(ctx, tx, g.ref)
		if err != nil {
			return false, nil, err
		}
		if exists != g.wantExists {
			reason := " does not exist"
			if exists {
				reason = " already exists"
			}
			c.logger.Debug("skipping replicated DDL statement", slog.String("statement", stmt.SQL),
				slog.String("reason", describeRef(g.ref)+reason))
			return false, nil, nil
		}
	}
	if len(stmt.RequiresRoles) > 0 {
		var missing []string
		if err := tx.QueryRow(ctx, `SELECT COALESCE(array_agg(r), '{}') FROM unnest($1::text[]) r
			WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r)`, stmt.RequiresRoles).Scan(&missing); err != nil {
			return false, nil, fmt.Errorf("failed to check destination roles: %w", err)
		}
		if len(missing) > 0 {
			return false, exceptions.NewDDLReplicationError("", fmt.Sprintf(
				"skipped %q because these roles do not exist on the destination: %s",
				stmt.SQL, strings.Join(missing, ", ")), nil, false), nil
		}
	}
	c.logger.Info("applying replicated DDL", slog.String("statement", stmt.SQL))
	if _, err := tx.Exec(ctx, stmt.SQL); err != nil {
		// only a statement the destination rejected blocks replication; anything else is retried
		if errors.As(err, new(*pgconn.PgError)) {
			return false, nil, exceptions.NewDDLReplicationError("", fmt.Sprintf("failed to apply %q", stmt.SQL), err, true)
		}
		return false, nil, fmt.Errorf("failed to apply %q: %w", stmt.SQL, err)
	}
	return true, nil, nil
}

// applyStatements applies a message's hoisted statements, or the others, counting them in res.
func (c *Applier) applyStatements(ctx context.Context, tx pgx.Tx, m *plannedDDL, hoisted bool, res *NormalizeResult) error {
	for _, stmt := range m.plan.Statements {
		if stmt.Hoist != hoisted {
			continue
		}
		applied, notice, err := c.applyDDLStatement(ctx, tx, stmt)
		if err != nil {
			return fmt.Errorf("replicated DDL at LSN %d (%s): %w", m.lsn, m.msg.Tag, err)
		}
		if applied {
			res.Applied++
		} else {
			res.Skipped++
		}
		if notice != nil {
			res.Notices = append(res.Notices, notice)
		}
	}
	return nil
}

// checkDestinationColumns verifies, before a DDL statement is applied, that the destination
// table has the columns the source table had before it. A difference means the destination
// drifted (or DDL was missed), and applying more DDL on top could lose data.
func checkDestinationColumns(ctx context.Context, tx pgx.Tx, pre *TableState, target Target) error {
	dest := target.Destination.String()
	var columns []string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(array_agg(attname::text), '{}') FROM pg_attribute
		WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped`, dest).Scan(&columns); err != nil {
		return fmt.Errorf("failed to read destination columns of %s: %w", dest, err)
	}
	if len(columns) == 0 {
		return exceptions.NewDDLReplicationError(pre.QName,
			fmt.Sprintf("destination table %s does not exist", dest), nil, true)
	}
	var missing []string
	for i := range pre.Columns {
		col := &pre.Columns[i]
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
			dest, strings.Join(missing, ", ")), nil, true)
	}
	return nil
}

// NormalizeRequest is what Normalize needs from NormalizeRecords.
type NormalizeRequest struct {
	// CatalogSchemas are the catalog's destination table schemas, the starting point before
	// replicated DDL changed any.
	CatalogSchemas    map[string]*protos.TableSchema
	FlowJobName       string
	RawTable          string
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

// plannedDDL is a DDL message of a batch with what normalize does around it.
type plannedDDL struct {
	batchDDL
	plan    Plan
	targets map[OID]ddlTarget
	updates []stateUpdate
	// for the segment merged before the message
	rewrites []labelRewrite
}

// Normalize normalizes batches that may contain replicated DDL.
func (c *Applier) Normalize(ctx context.Context, req *NormalizeRequest, n Normalizer) (NormalizeResult, error) {
	// kept in memory across the batches: they are applied in order, and only they change these
	states, err := c.loadObjectStates(ctx, req.FlowJobName)
	if err != nil {
		return NormalizeResult{}, err
	}
	schemas, err := c.loadDDLTableSchemas(ctx, req.FlowJobName, req.CatalogSchemas)
	if err != nil {
		return NormalizeResult{}, err
	}
	byOID, err := mappingsBySourceOID(req.TableMappings, schemas)
	if err != nil {
		return NormalizeResult{}, err
	}
	var result NormalizeResult
	for batchID := req.StartBatchID; batchID <= req.EndBatchID; batchID++ {
		ddls, err := c.loadBatchDDL(ctx, req.FlowJobName, batchID)
		if err != nil {
			return NormalizeResult{}, err
		}
		if err := n.PrepareBatch(ctx, batchID); err != nil {
			return NormalizeResult{}, err
		}

		planned := make([]plannedDDL, 0, len(ddls))
		for _, d := range ddls {
			m := plannedDDL{batchDDL: d}
			// the segment before the message is merged with the states before it
			if m.rewrites, err = enumRewrites(states, byOID); err != nil {
				return NormalizeResult{}, err
			}
			if d.msg.Error != "" {
				return NormalizeResult{}, exceptions.NewDDLReplicationError("", fmt.Sprintf(
					"the source could not capture a %s statement (%s: %s); fix the cause, then resync the affected tables. Query: %s",
					d.msg.Tag, d.msg.SQLState, d.msg.Error, d.msg.Query), nil, true)
			}
			// read before prepareMessage forgets the former labels a message reuses
			reused, err := reusedLabelNotices(states, d.msg)
			if err != nil {
				return NormalizeResult{}, err
			}
			// in order: each message's before state is what the previous ones left
			if m.updates, err = prepareMessage(d.msg, states); err != nil {
				return NormalizeResult{}, err
			}
			ancestors, err := storedAncestors(d.msg, states)
			if err != nil {
				return NormalizeResult{}, err
			}
			var planTargets map[OID]Target
			if planTargets, m.targets, err = newDDLTargets(req, withStoredTables(d.mirrored, d.msg, ancestors, byOID)); err != nil {
				return NormalizeResult{}, err
			}
			planTargets = withDescendants(planTargets, ancestors)
			if m.plan, err = PlanMessage(d.msg, planTargets); err != nil {
				return NormalizeResult{}, exceptions.NewDDLReplicationError("", "failed to plan "+d.msg.Tag, err, true)
			}
			m.plan.Notices = append(m.plan.Notices, reused...)
			planned = append(planned, m)
		}
		finalRewrites, err := enumRewrites(states, byOID)
		if err != nil {
			return NormalizeResult{}, err
		}

		batch, err := c.normalizeBatch(ctx, req, batchID, n, planned, finalRewrites, schemas)
		if err != nil {
			return NormalizeResult{}, err
		}
		result.Rows += batch.Rows
		result.Applied += batch.Applied
		result.Skipped += batch.Skipped
		result.Notices = append(result.Notices, batch.Notices...)
		if len(planned) > 0 {
			c.logger.Info("normalize: committed batch with replicated DDL to destination",
				slog.Int64("batchID", batchID), slog.Int("ddlMessages", len(planned)), slog.Int("rowsAffected", batch.Rows),
				slog.Int64("statementsApplied", batch.Applied), slog.Int64("statementsSkipped", batch.Skipped),
				slog.Int("notices", len(batch.Notices)))
		}
		c.updateCatalogSchemas(ctx, req.FlowJobName, planned, schemas)
	}
	return result, nil
}

// updateCatalogSchemas copies the schemas replicated DDL changed to the catalog, which the UI,
// resync and the next pull read. peerdb_ddl_table_schemas stays the authority for normalize, so
// a failure here is only logged; the next batch with DDL on the table repeats it.
func (c *Applier) updateCatalogSchemas(
	ctx context.Context, flowJobName string, planned []plannedDDL, schemas map[string]*protos.TableSchema,
) {
	var tables []string
	for i := range planned {
		for _, t := range planned[i].targets {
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
	planned []plannedDDL,
	finalRewrites []labelRewrite,
	schemas map[string]*protos.TableSchema,
) (NormalizeResult, error) {
	done, err := c.loadProgress(ctx, req.FlowJobName, batchID)
	if err != nil {
		return NormalizeResult{}, fmt.Errorf("failed to load replicated DDL progress: %w", err)
	}
	tx, err := c.beginTx(ctx)
	if err != nil {
		return NormalizeResult{}, err
	}
	defer func() { shared.RollbackTx(tx, c.logger) }()

	var res NormalizeResult
	for segment := range len(planned) + 1 {
		seg := int32(segment)
		if seg >= done.merged {
			rewrites := finalRewrites
			if segment < len(planned) {
				rewrites = planned[segment].rewrites
			}
			if err := c.rewriteFormerLabels(ctx, tx, req.RawTable, batchID, seg, rewrites); err != nil {
				return NormalizeResult{}, err
			}
			rows, err := n.MergeSegment(ctx, tx, batchID, seg, schemas)
			if err != nil {
				return NormalizeResult{}, err
			}
			res.Rows += rows
		}
		if segment == len(planned) {
			break
		}
		if seg < done.applied {
			continue // committed by an earlier attempt, and so are its schema changes
		}

		m := &planned[segment]
		if slices.ContainsFunc(m.plan.Statements, func(stmt Statement) bool { return stmt.Hoist }) {
			if err := c.storeProgress(ctx, tx, req.FlowJobName, batchID, progress{merged: seg + 1, applied: seg}); err != nil {
				return NormalizeResult{}, err
			}
			if err := tx.Commit(ctx); err != nil {
				return NormalizeResult{}, fmt.Errorf("failed to commit normalize transaction before replicated DDL: %w", err)
			}
			if tx, err = c.beginTx(ctx); err != nil {
				return NormalizeResult{}, err
			}
			if err := c.applyStatements(ctx, tx, m, true, &res); err != nil {
				return NormalizeResult{}, err
			}
			if err := tx.Commit(ctx); err != nil {
				return NormalizeResult{}, fmt.Errorf("failed to commit replicated DDL: %w", err)
			}
			if tx, err = c.beginTx(ctx); err != nil {
				return NormalizeResult{}, err
			}
		}
		if err := c.applyMessage(ctx, tx, req, n, m, schemas, &res); err != nil {
			return NormalizeResult{}, err
		}
	}

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s.%s WHERE mirror_job_name = $1 AND batch_id = $2`,
		common.QuoteIdentifier(c.metadataSchema), ddlProgressTable), req.FlowJobName, batchID); err != nil {
		return NormalizeResult{}, fmt.Errorf("failed to clear replicated DDL progress: %w", err)
	}
	if err := n.FinishBatch(ctx, tx, batchID); err != nil {
		return NormalizeResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return NormalizeResult{}, fmt.Errorf("failed to commit normalize transaction: %w", err)
	}
	return res, nil
}

// applyMessage applies, in tx, a message's statements other than the hoisted ones, and stores
// the object states and table schemas it leaves.
func (c *Applier) applyMessage(
	ctx context.Context,
	tx pgx.Tx,
	req *NormalizeRequest,
	n Normalizer,
	m *plannedDDL,
	schemas map[string]*protos.TableSchema,
	res *NormalizeResult,
) error {
	type changedTable struct {
		change *TableChange
		target ddlTarget
	}
	tables := make([]changedTable, 0, len(m.msg.Tables))
	for i := range m.msg.Tables {
		change := &m.msg.Tables[i]
		if t, ok := m.targets[change.OID]; ok && change.Post != nil {
			tables = append(tables, changedTable{change: change, target: t})
		}
	}
	for _, t := range tables {
		if t.change.Pre == nil {
			continue
		}
		if err := checkDestinationColumns(ctx, tx, t.change.Pre, t.target.target); err != nil {
			return err
		}
	}
	if err := c.applyStatements(ctx, tx, m, false, res); err != nil {
		return err
	}
	if err := c.storeObjectStates(ctx, tx, req.FlowJobName, m.updates); err != nil {
		return err
	}
	for _, notice := range m.plan.Notices {
		if notice.Page {
			c.logger.Warn("replicated DDL needs an operator", slog.String("object", notice.Object),
				slog.String("message", notice.Message))
			res.Notices = append(res.Notices, exceptions.NewDDLReplicationError(notice.Object, notice.Message, nil, false))
		} else {
			c.logger.Info("replicated DDL notice", slog.String("object", notice.Object), slog.String("message", notice.Message))
		}
	}
	changed := make([]string, 0, len(tables))
	for _, t := range tables {
		base, ok := schemas[t.target.destination]
		if !ok {
			continue
		}
		schema := DeriveTableSchema(base, t.change.Post, t.target.target)
		schemas[t.target.destination] = schema
		if err := c.storeDDLTableSchema(ctx, tx, req.FlowJobName, t.target.destination, schema); err != nil {
			return err
		}
		changed = append(changed, t.target.destination)
	}
	if len(changed) == 0 {
		return nil
	}
	return n.SchemasChanged(ctx, tx, changed)
}
