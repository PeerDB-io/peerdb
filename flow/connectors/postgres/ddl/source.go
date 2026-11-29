package ddl

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// The source side of DDL replication: checking the capture an operator installed with
// InstallCommand, and emitting the state a mirror's tables start from. Capture keeps no published
// tables on the source: what it stores there is UNLOGGED.

// installHint says who runs the script, and names it the way the UIs that show these messages
// present it.
const installHint = "have a role that can create event triggers (a superuser, or the provider's administrator" +
	" role such as rds_superuser) run the DDL capture script shown when you enable Replicate DDL"

type execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// CheckCapture verifies that this PeerDB's version of capture is installed, that the tables are
// not partitions or inheritance children, and that the connection's user can describe them with
// capture, by doing what TrackTables does in a transaction that is rolled back. Logical decoding
// messages reach pgoutput only from Postgres 14 on.
func CheckCapture(ctx context.Context, conn *pgx.Conn, sourceTables []string) error {
	pgVersion, err := shared.GetMajorVersion(ctx, conn)
	if err != nil {
		return fmt.Errorf("failed to get Postgres version: %w", err)
	}
	if pgVersion < shared.POSTGRES_14 {
		return fmt.Errorf("DDL replication requires Postgres 14 or later on the source, found %d", pgVersion)
	}
	if err := CheckInstalledVersion(ctx, conn); err != nil {
		return err
	}
	if err := checkRoots(ctx, conn, sourceTables); err != nil {
		return err
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer shared.RollbackTx(tx, internal.LoggerFromCtx(ctx))
	return baseline(ctx, tx, sourceTables)
}

// CheckInstalledVersion verifies that capture is installed at exactly this PeerDB's version.
func CheckInstalledVersion(ctx context.Context, conn *pgx.Conn) error {
	installed, err := InstalledVersion(ctx, conn)
	if err != nil {
		return err
	}
	switch installed {
	case Version:
		return nil
	case 0:
		return exceptions.NewDDLReplicationError("", "DDL capture is not installed on the source database: "+
			installHint, nil, true)
	default:
		return exceptions.NewDDLReplicationError("", fmt.Sprintf("DDL capture on the source is version %d, and this"+
			" PeerDB version needs %d: %s", installed, Version, installHint), nil, true)
	}
}

// InstalledVersion is the version of capture installed on the source database, 0 when none is.
func InstalledVersion(ctx context.Context, conn *pgx.Conn) (int32, error) {
	// the catalog, unlike to_regproc, is readable without USAGE on the schema, so a user the script
	// was not run for gets a permission error below rather than "not installed"
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_proc p
		JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = '_peerdb_ddl' AND p.proname = 'capture_version')`).Scan(&exists); err != nil {
		return 0, fmt.Errorf("failed to check for installed DDL capture: %w", err)
	}
	if !exists {
		return 0, nil
	}
	var version int32
	if err := conn.QueryRow(ctx, `SELECT _peerdb_ddl.capture_version()`).Scan(&version); err != nil {
		return 0, permissionError(fmt.Errorf("failed to check installed DDL capture version: %w", err))
	}
	return version, nil
}

// permissionError explains what to do when the source refuses the peer's user access to capture,
// which happens when the script was run for another user.
func permissionError(err error) error {
	if shared.IsSQLStateError(err, pgerrcode.InsufficientPrivilege) {
		return exceptions.NewDDLReplicationError("", "the source peer's user may not use DDL capture: "+
			installHint+" for this user, which grants it what PeerDB uses", err, true)
	}
	return err
}

// checkRoots rejects partitions and inheritance children. DDL on a parent recurses into them, and
// the destination reproduces it through its own parent, so a mirror that replicates DDL mirrors
// the parent, whose descendants replicate with it.
func checkRoots(ctx context.Context, conn *pgx.Conn, sourceTables []string) error {
	schemas, tables, err := splitTables(sourceTables)
	if err != nil {
		return err
	}
	rows, err := conn.Query(ctx, `SELECT n.nspname, c.relname FROM unnest($1::text[], $2::text[]) AS t(s, r)
		JOIN pg_catalog.pg_namespace n ON n.nspname = t.s
		JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.r
		WHERE EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid = c.oid)
		ORDER BY 1, 2`, schemas, tables)
	if err != nil {
		return fmt.Errorf("failed to check for partitions among the source tables: %w", err)
	}
	children, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var t common.QualifiedTable
		err := row.Scan(&t.Namespace, &t.Table)
		return t.String(), err
	})
	if err != nil {
		return fmt.Errorf("failed to check for partitions among the source tables: %w", err)
	}
	if len(children) > 0 {
		return fmt.Errorf("%s: with replicate_ddl, partitions and inheritance children replicate with their parent;"+
			" mirror the parent instead", strings.Join(children, ", "))
	}
	return nil
}

func splitTables(sourceTables []string) ([]string, []string, error) {
	schemas := make([]string, 0, len(sourceTables))
	tables := make([]string, 0, len(sourceTables))
	for _, t := range sourceTables {
		qt, err := common.ParseTableIdentifier(t)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid source table %s: %w", t, err)
		}
		schemas = append(schemas, qt.Namespace)
		tables = append(tables, qt.Table)
	}
	return schemas, tables, nil
}

// TrackTables emits the state PeerDB starts from for a mirror's tables, and every user-defined
// type, as a message on the replication stream: right after the slot is created, and when tables
// are added.
func TrackTables(ctx context.Context, conn *pgx.Conn, sourceTables []string) error {
	if err := baseline(ctx, conn, sourceTables); err != nil {
		return err
	}
	internal.LoggerFromCtx(ctx).Info("described tables for DDL replication", slog.Int("tables", len(sourceTables)))
	return nil
}

func baseline(ctx context.Context, conn execer, sourceTables []string) error {
	schemas, tables, err := splitTables(sourceTables)
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, `SELECT _peerdb_ddl.baseline(ARRAY(
		SELECT c.oid FROM unnest($1::text[], $2::text[]) AS t(s, r)
		JOIN pg_catalog.pg_namespace n ON n.nspname = t.s
		JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.r))`, schemas, tables); err != nil {
		return permissionError(fmt.Errorf("failed to describe source tables for DDL capture: %w", err))
	}
	return nil
}

// Decoded is a captured DDL message, as pull hands it to the destination.
type Decoded struct {
	// CommandTag of the captured statement, e.g. ALTER TABLE
	CommandTag string
	// Payload to store and apply on the destination
	Payload []byte
	// RelIDs are the source relids the message describes
	RelIDs []uint32
	// Tables are the relations the message describes, as the statement left them
	Tables []TableChange
}

// Decode checks that this PeerDB can apply a captured message's payload. The source is trusted:
// messages are not authenticated, so a role that calls pg_logical_emit_message with MessagePrefix
// can inject DDL. GRANT and REVOKE do not say what they changed, so their messages are completed
// with the mirrored relations' ACLs, read from the source now.
func Decode(ctx context.Context, conn *pgx.Conn, payload []byte, mirroredRelIDs []uint32) (Decoded, error) {
	msg, err := DecodePayload(payload)
	if err != nil {
		return Decoded{}, err
	}
	if msg.Scope == ScopeACL {
		if payload, err = withACLs(ctx, conn, payload, mirroredRelIDs); err != nil {
			return Decoded{}, err
		}
	}
	relIDs := make([]uint32, 0, len(msg.Tables))
	for _, table := range msg.Tables {
		relIDs = append(relIDs, uint32(table.OID))
	}
	if msg.Scope == ScopeACL {
		relIDs = append(relIDs, mirroredRelIDs...)
	}
	return Decoded{CommandTag: msg.Tag, Payload: payload, RelIDs: relIDs, Tables: msg.Tables}, nil
}

// withACLs adds the current owner and ACL of each mirrored relation to the payload ("acls").
func withACLs(ctx context.Context, conn *pgx.Conn, payload []byte, relIDs []uint32) ([]byte, error) {
	rows, err := conn.Query(ctx, `SELECT oid, pg_get_userbyid(relowner), relacl::text[] FROM pg_class WHERE oid = ANY($1)`,
		relIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to read ACLs of mirrored tables: %w", err)
	}
	acls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ACLState, error) {
		var a ACLState
		var oid uint32
		err := row.Scan(&oid, &a.Owner, &a.ACL)
		a.OID = OID(oid)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read ACLs of mirrored tables: %w", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, err
	}
	if m["acls"], err = json.Marshal(acls); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}
