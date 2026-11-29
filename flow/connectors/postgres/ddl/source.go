package ddl

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// The source side of DDL replication: installing capture (capture.sql) for a mirror, emitting
// the state its tables start from, and removing capture. Capture keeps no published tables on
// the source: what it stores there is UNLOGGED.

const scriptHint = "the DDL capture script for this peer (shown in the UI when you enable Replicate DDL, and returned" +
	" by GET /v1/peers/postgres/ddl_capture_script?peer_name=<peer>)"

type execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// CheckPrerequisites verifies that capture can be installed for a mirror and that the mirror
// can use it, by doing what installation does in a transaction that is rolled back. Logical
// decoding messages reach pgoutput only from Postgres 14 on.
func CheckPrerequisites(
	ctx context.Context, conn *pgx.Conn, flowJobName string, publication string, sourceTables []string,
) error {
	pgVersion, err := shared.GetMajorVersion(ctx, conn)
	if err != nil {
		return fmt.Errorf("failed to get Postgres version: %w", err)
	}
	if pgVersion < shared.POSTGRES_14 {
		return fmt.Errorf("DDL replication requires Postgres 14 or later on the source, found %d", pgVersion)
	}
	if _, _, err := splitTables(sourceTables); err != nil {
		return err
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer shared.RollbackTx(tx, internal.LoggerFromCtx(ctx))
	if err := install(ctx, tx, flowJobName); err != nil {
		return permissionError(err)
	}
	// what setup does next: describe the tables
	if err := baseline(ctx, tx, sourceTables); err != nil {
		return permissionError(err)
	}
	return nil
}

// permissionError explains what DDL replication needs when the source refused it.
func permissionError(err error) error {
	if shared.IsSQLStateError(err, pgerrcode.InsufficientPrivilege) {
		return fmt.Errorf("DDL replication needs DDL capture installed on the source, which takes a user that can"+
			" create event triggers: a superuser, or the provider's administrator role (such as rds_superuser on"+
			" Amazon RDS and Aurora). Either give the source peer's user that role, or have such a user run %s,"+
			" which grants PeerDB what it needs: %w", scriptHint, err)
	}
	return fmt.Errorf("DDL replication cannot be set up on the source: %w", err)
}

// Install installs (or upgrades) capture and registers the mirror. It runs before the
// replication slot is created, so that no DDL after the slot's starting point goes uncaptured;
// TrackTables describes the tables once the slot exists.
func Install(ctx context.Context, conn *pgx.Conn, flowJobName string, publication string, sourceTables []string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer shared.RollbackTx(tx, internal.LoggerFromCtx(ctx))
	if err := install(ctx, tx, flowJobName); err != nil {
		return permissionError(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit DDL capture installation: %w", err)
	}
	if installed, err := readInstallation(ctx, conn); err == nil {
		internal.LoggerFromCtx(ctx).Info("DDL capture ready on source",
			slog.Int("version", int(installed.Version)), slog.Bool("userManaged", installed.UserManaged),
			slog.String("publication", publication), slog.Int("tables", len(sourceTables)))
	}
	return nil
}

func install(ctx context.Context, tx pgx.Tx, flowJobName string) error {
	installed, err := readInstallation(ctx, tx)
	if err != nil {
		return err
	}
	switch {
	case installed.UserManaged:
		// a superuser installed it for us: use it as it is
		if installed.Version < Version {
			return fmt.Errorf("DDL capture on the source is version %d, and this PeerDB version installs %d: have a"+
				" superuser run %s", installed.Version, Version, scriptHint)
		}
	case installed.Version > Version:
		// a newer PeerDB installed it; it knows how to serve this mirror too
		internal.LoggerFromCtx(ctx).Warn("newer DDL capture already installed on source, keeping it",
			slog.Int("installed", int(installed.Version)), slog.Int("version", Version))
	default:
		var role string
		if err := tx.QueryRow(ctx, `SELECT current_user`).Scan(&role); err != nil {
			return fmt.Errorf("failed to read the current user: %w", err)
		}
		if _, err := tx.Exec(ctx, InstallSQL(ManagedByPeerDB, []string{role})); err != nil {
			return fmt.Errorf("failed to install DDL capture on source: %w", err)
		}
	}
	return register(ctx, tx, flowJobName)
}

func register(ctx context.Context, conn execer, flowJobName string) error {
	if _, err := conn.Exec(ctx, `INSERT INTO _peerdb_ddl.mirrors (flow_job_name) VALUES ($1)
		ON CONFLICT (flow_job_name) DO NOTHING`, flowJobName); err != nil {
		return fmt.Errorf("failed to register mirror for DDL capture: %w", err)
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
// are added. It does nothing when capture is not installed for the mirror.
func TrackTables(ctx context.Context, conn *pgx.Conn, flowJobName string, sourceTables []string) error {
	registered, err := isRegistered(ctx, conn, flowJobName)
	if err != nil || !registered {
		return err
	}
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
		return fmt.Errorf("failed to describe source tables for DDL capture: %w", err)
	}
	return nil
}

func isRegistered(ctx context.Context, conn queryRower, flowJobName string) (bool, error) {
	var registered bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass('_peerdb_ddl.mirrors') IS NOT NULL`).Scan(&registered); err != nil {
		return false, fmt.Errorf("failed to check for DDL capture: %w", err)
	}
	if !registered {
		return false, nil
	}
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM _peerdb_ddl.mirrors WHERE flow_job_name = $1)`,
		flowJobName).Scan(&registered); err != nil {
		return false, fmt.Errorf("failed to check DDL capture registration: %w", err)
	}
	return registered, nil
}

// Uninstall unregisters the mirror, and removes capture once no mirror uses it. It leaves
// user-managed installations alone, and removes nothing when the registry was lost (after a
// crash) and so cannot say whether other mirrors still use it.
func Uninstall(ctx context.Context, conn *pgx.Conn, flowJobName string) error {
	registered, err := isRegistered(ctx, conn, flowJobName)
	if err != nil || !registered {
		return err
	}
	installed, err := readInstallation(ctx, conn)
	if err != nil {
		return err
	}
	if installed.UserManaged {
		// whoever installed it removes it, see README.md
		internal.LoggerFromCtx(ctx).Info("leaving user-managed DDL capture on the source in place")
		return nil
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer shared.RollbackTx(tx, internal.LoggerFromCtx(ctx))
	if _, err := tx.Exec(ctx, `SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtext('_peerdb_ddl_install'))`); err != nil {
		return fmt.Errorf("failed to lock DDL capture installation: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM _peerdb_ddl.mirrors WHERE flow_job_name = $1`, flowJobName); err != nil {
		return fmt.Errorf("failed to unregister mirror from DDL capture: %w", err)
	}
	var remaining int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM _peerdb_ddl.mirrors`).Scan(&remaining); err != nil {
		return fmt.Errorf("failed to count mirrors using DDL capture: %w", err)
	}
	if remaining == 0 {
		if _, err := tx.Exec(ctx, UninstallSQL); err != nil {
			return fmt.Errorf("failed to remove DDL capture from source: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return fmt.Errorf("failed to commit DDL capture removal: %w", err)
	}
	if remaining == 0 {
		internal.LoggerFromCtx(ctx).Info("removed DDL capture from source: no mirror uses it")
	} else {
		internal.LoggerFromCtx(ctx).Info("unregistered mirror from DDL capture", slog.Int64("remainingMirrors", remaining))
	}
	return nil
}

// EnsureRegistered registers the mirror again when a pull starts. The registry is UNLOGGED on
// the source, so a crash or failover empties it, and Uninstall reads it to know whether other
// mirrors still use capture.
func EnsureRegistered(ctx context.Context, conn *pgx.Conn, flowJobName string) error {
	installed, err := readInstallation(ctx, conn)
	if err != nil {
		return err
	}
	if installed.Version == 0 {
		return errors.New("DDL capture is not installed on the source database")
	}
	return register(ctx, conn, flowJobName)
}

// Installation reports the capture installed on the source database.
func Installation(ctx context.Context, conn *pgx.Conn) (ddlhooks.Installation, error) {
	return readInstallation(ctx, conn)
}

func readInstallation(ctx context.Context, conn queryRower) (ddlhooks.Installation, error) {
	var installed ddlhooks.Installation
	var hasVersion, hasManagedBy bool
	if err := conn.QueryRow(ctx, `SELECT to_regproc('_peerdb_ddl.capture_version') IS NOT NULL,
		to_regproc('_peerdb_ddl.managed_by') IS NOT NULL`).Scan(&hasVersion, &hasManagedBy); err != nil {
		return installed, fmt.Errorf("failed to check for installed DDL capture: %w", err)
	}
	if hasVersion {
		if err := conn.QueryRow(ctx, `SELECT _peerdb_ddl.capture_version()`).Scan(&installed.Version); err != nil {
			return installed, fmt.Errorf("failed to check installed DDL capture version: %w", err)
		}
	}
	if hasManagedBy {
		var managedBy string
		if err := conn.QueryRow(ctx, `SELECT _peerdb_ddl.managed_by()`).Scan(&managedBy); err != nil {
			return installed, fmt.Errorf("failed to check who manages DDL capture: %w", err)
		}
		installed.UserManaged = managedBy == ManagedByUser
	}
	return installed, nil
}

// OutdatedNotice asks the operator to upgrade an installation older than this PeerDB's that it
// can still read messages from.
func OutdatedNotice(installed ddlhooks.Installation) error {
	if installed.Version == 0 || installed.Version >= Version {
		return nil
	}
	return fmt.Errorf("DDL capture on the source is version %d, and this PeerDB version installs %d. Replication"+
		" continues, but have a superuser run %s", installed.Version, Version, scriptHint)
}
