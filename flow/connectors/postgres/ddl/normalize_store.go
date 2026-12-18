package ddl

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// What normalize reads and writes while it applies replicated DDL: the batch's DDL messages, the
// segment schemas, the object states and the raw rows of renamed enum labels.

// batchDDL is one DDL message of a batch, read back from peerdb_ddl_log.
type batchDDL struct {
	msg      *Message
	mirrored map[uint32]string
	lsn      int64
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
		result = append(result, batchDDL{lsn: lsn, mirrored: mirrored, msg: msg})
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
	schemas := maps.Clone(catalog)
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

func (c *Applier) loadObjectStates(ctx context.Context, flowJobName string) (objectStates, error) {
	rows, err := c.conn.Query(ctx, fmt.Sprintf(`SELECT classid, objid, state FROM %s.%s WHERE mirror_job_name = $1`,
		common.QuoteIdentifier(c.metadataSchema), ddlObjectStateTable), flowJobName)
	if err != nil {
		return nil, fmt.Errorf("failed to load the state of replicated objects: %w", err)
	}
	states := make(objectStates)
	var class string
	var oid int64
	var state []byte
	if _, err := pgx.ForEachRow(rows, []any{&class, &oid, &state}, func() error {
		states[objectKey{class: class, oid: OID(oid)}] = append(json.RawMessage(nil), state...)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to read the state of replicated objects: %w", err)
	}
	return states, nil
}

func (c *Applier) storeObjectStates(ctx context.Context, tx pgx.Tx, flowJobName string, updates []stateUpdate) error {
	for _, u := range updates {
		var err error
		if u.state == nil {
			_, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s.%s WHERE mirror_job_name = $1 AND classid = $2 AND objid = $3`,
				common.QuoteIdentifier(c.metadataSchema), ddlObjectStateTable), flowJobName, u.key.class, int64(u.key.oid))
		} else {
			_, err = tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s.%s (mirror_job_name, classid, objid, state) VALUES ($1, $2, $3, $4)
				ON CONFLICT (mirror_job_name, classid, objid) DO UPDATE SET state = EXCLUDED.state`,
				common.QuoteIdentifier(c.metadataSchema), ddlObjectStateTable), flowJobName, u.key.class, int64(u.key.oid),
				string(u.state))
		}
		if err != nil {
			return fmt.Errorf("failed to store the state of a replicated object: %w", err)
		}
	}
	return nil
}

// rewriteFormerLabels applies a segment's rewrites to its raw rows.
func (c *Applier) rewriteFormerLabels(
	ctx context.Context, tx pgx.Tx, rawTable string, batchID int64, segment int32, rewrites []labelRewrite,
) error {
	for _, r := range rewrites {
		// whether a jsonb column of the raw row holds the former label, and the value with it renamed
		hasData, hasMatch := "_peerdb_data->>$1 = $2", "_peerdb_match_data->>$1 = $2"
		newData, newMatch := "to_jsonb($3::text)", "to_jsonb($3::text)"
		if r.array {
			hasData, hasMatch = "$2 = ANY((_peerdb_data->>$1)::text[])", "$2 = ANY((_peerdb_match_data->>$1)::text[])"
			newData = "to_jsonb(array_replace((_peerdb_data->>$1)::text[], $2::text, $3::text)::text)"
			newMatch = "to_jsonb(array_replace((_peerdb_match_data->>$1)::text[], $2::text, $3::text)::text)"
		}
		// the destination table is tested first, so only this column's values are read as arrays
		tag, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %[1]s.%[2]s SET
			_peerdb_data = CASE WHEN %[4]s THEN jsonb_set(_peerdb_data, ARRAY[$1], %[5]s) ELSE _peerdb_data END,
			_peerdb_match_data = CASE WHEN %[6]s THEN jsonb_set(_peerdb_match_data, ARRAY[$1], %[7]s)
			  ELSE _peerdb_match_data END
			WHERE _peerdb_batch_id = $4 AND %[3]s = $5
			  AND CASE WHEN _peerdb_destination_table_name = $6 THEN %[4]s OR %[6]s ELSE false END`,
			common.QuoteIdentifier(c.metadataSchema), common.QuoteIdentifier(rawTable), SeqColumn,
			hasData, newData, hasMatch, newMatch),
			r.column, r.from, r.to, batchID, segment, r.table)
		if err != nil {
			return fmt.Errorf("failed to rewrite renamed enum labels in raw rows: %w", err)
		}
		if tag.RowsAffected() > 0 {
			c.logger.Info("rewrote rows decoded with a renamed enum label", slog.String("table", r.table),
				slog.String("column", r.column), slog.String("from", r.from), slog.String("to", r.to), slog.Bool("array", r.array),
				slog.Int64("batchID", batchID), slog.Int64("rows", tag.RowsAffected()))
		}
	}
	return nil
}
