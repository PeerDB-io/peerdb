package connpostgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.temporal.io/sdk/temporal"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// The pg_dump schema migration applies the dump with ON_ERROR_ROLLBACK, so a
// CREATE EXTENSION the destination can't run is only skipped, and so is every
// object that depends on it (a column of the extension's type, an index using
// its operator class, ...). The mirror then fails much later and far from the
// cause. Extensions are therefore created on the destination before the dump,
// and setup fails at once, naming them, when the destination can't install
// them.

// pgExtension is an extension installed in a database.
type pgExtension struct {
	Name    string
	Schema  string
	Version string
	// Requires names the installed extensions this one depends on.
	Requires []string
}

// missingExtension is a source extension the destination can't install.
type missingExtension struct {
	pgExtension
	// AvailableVersions are the versions the destination can install; empty
	// when it can't install the extension at all.
	AvailableVersions []string
}

func (m missingExtension) String() string {
	if len(m.AvailableVersions) == 0 {
		return fmt.Sprintf("%s %s (not available)", m.Name, m.Version)
	}
	return fmt.Sprintf("%s %s (available versions: %s)", m.Name, m.Version, strings.Join(m.AvailableVersions, ", "))
}

// extensionPlan is what the destination needs for the source's extensions.
type extensionPlan struct {
	// Create are the extensions to create, dependencies first.
	Create []pgExtension
	// Missing are the extensions the destination can't install.
	Missing []missingExtension
	// Warnings describe extensions the destination already has, but in another
	// schema or at another version. They are left alone: changing an existing
	// extension could break whatever else on the destination uses it.
	Warnings []string
	// Schemas are the extension schemas the destination has, or will have once
	// Create runs, so the dump's own CREATE SCHEMA for them must tolerate it.
	Schemas []string
}

// planExtensions decides, for each source extension, whether the destination
// already has it, can create it at the source's version, or can't install it.
// The source's version is required so the dumped objects match what the
// extension provides; installedOnDst and availableOnDst are keyed by name.
func planExtensions(
	src []pgExtension, installedOnDst map[string]pgExtension, availableOnDst map[string][]string,
) extensionPlan {
	var plan extensionPlan
	for _, ext := range sortExtensionsByDependency(src) {
		if dst, ok := installedOnDst[ext.Name]; ok {
			if dst.Schema != ext.Schema {
				plan.Warnings = append(plan.Warnings, fmt.Sprintf(
					"extension %s is in schema %s on the source but in schema %s on the destination",
					ext.Name, ext.Schema, dst.Schema))
			} else {
				plan.Schemas = append(plan.Schemas, ext.Schema)
			}
			if dst.Version != ext.Version {
				plan.Warnings = append(plan.Warnings, fmt.Sprintf(
					"extension %s is at version %s on the source but at version %s on the destination",
					ext.Name, ext.Version, dst.Version))
			}
			continue
		}
		if available := availableOnDst[ext.Name]; !slices.Contains(available, ext.Version) {
			plan.Missing = append(plan.Missing, missingExtension{pgExtension: ext, AvailableVersions: available})
			continue
		}
		plan.Create = append(plan.Create, ext)
		plan.Schemas = append(plan.Schemas, ext.Schema)
	}
	slices.Sort(plan.Schemas)
	plan.Schemas = slices.Compact(plan.Schemas)
	return plan
}

// sortExtensionsByDependency orders extensions so each comes after the ones it
// requires (CREATE EXTENSION fails otherwise), and by name where that leaves a
// choice, so the order is stable.
func sortExtensionsByDependency(exts []pgExtension) []pgExtension {
	pending := slices.SortedFunc(slices.Values(exts), func(a, b pgExtension) int { return cmp.Compare(a.Name, b.Name) })
	sorted := make([]pgExtension, 0, len(pending))
	done := make(map[string]bool, len(pending))
	inList := make(map[string]bool, len(pending))
	for _, ext := range pending {
		inList[ext.Name] = true
	}
	ready := func(ext pgExtension) bool {
		for _, req := range ext.Requires {
			// a requirement outside the list (plpgsql) is already installed
			if inList[req] && !done[req] {
				return false
			}
		}
		return true
	}
	for len(pending) > 0 {
		i := slices.IndexFunc(pending, ready)
		if i < 0 {
			// a dependency cycle can't be created in any order; keep the rest
			// as they are and let CREATE EXTENSION report it
			return append(sorted, pending...)
		}
		sorted = append(sorted, pending[i])
		done[pending[i].Name] = true
		pending = slices.Delete(pending, i, i+1)
	}
	return sorted
}

// createExtensionSQL returns the statements that create ext on the
// destination as it is on the source. They are no-ops when the objects exist,
// so a retry after a partial failure is safe. A missing schema is created
// first because CREATE EXTENSION ... WITH SCHEMA doesn't create it; an
// existing one is left out, as CREATE SCHEMA IF NOT EXISTS still requires the
// CREATE privilege on the database.
func createExtensionSQL(ext pgExtension, schemaExists bool) []string {
	var stmts []string
	if !schemaExists {
		stmts = append(stmts, "CREATE SCHEMA IF NOT EXISTS "+common.QuoteIdentifier(ext.Schema))
	}
	return append(stmts, fmt.Sprintf("CREATE EXTENSION IF NOT EXISTS %s WITH SCHEMA %s VERSION %s",
		common.QuoteIdentifier(ext.Name), common.QuoteIdentifier(ext.Schema), utils.QuoteLiteral(ext.Version)))
}

// extensionsNotAvailableError is the non-retryable error for extensions the
// destination can't install. It lists them all, so they can be installed in
// one go rather than one failed setup at a time.
func extensionsNotAvailableError(missing []missingExtension) error {
	names := make([]string, 0, len(missing))
	for _, m := range missing {
		names = append(names, m.String())
	}
	return temporal.NewNonRetryableApplicationError(
		"the destination can't install these extensions used by the source, install them on the destination: "+
			strings.Join(names, "; "),
		exceptions.ApplicationErrorTypeIrrecoverableExtensionNotAvailable.String(), nil)
}

// getExtensions lists a database's extensions, except plpgsql, which every
// database has. Requires comes from the extension's dependencies in pg_depend.
func getExtensions(ctx context.Context, conn *pgx.Conn) ([]pgExtension, error) {
	rows, err := conn.Query(ctx, `
		SELECT e.extname, n.nspname, e.extversion,
			coalesce(array_agg(r.extname ORDER BY r.extname) FILTER (WHERE r.extname IS NOT NULL), '{}')
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		LEFT JOIN pg_depend d ON d.classid = 'pg_extension'::regclass AND d.objid = e.oid
			AND d.refclassid = 'pg_extension'::regclass AND d.deptype = 'n'
		LEFT JOIN pg_extension r ON r.oid = d.refobjid
		WHERE e.extname <> 'plpgsql'
		GROUP BY e.extname, n.nspname, e.extversion
		ORDER BY e.extname`)
	if err != nil {
		return nil, fmt.Errorf("failed to list extensions: %w", err)
	}
	exts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pgExtension, error) {
		var ext pgExtension
		err := row.Scan(&ext.Name, &ext.Schema, &ext.Version, &ext.Requires)
		return ext, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list extensions: %w", err)
	}
	return exts, nil
}

// getAvailableExtensionVersions returns, by name, the versions of the named
// extensions the database's server can install.
func getAvailableExtensionVersions(ctx context.Context, conn *pgx.Conn, names []string) (map[string][]string, error) {
	rows, err := conn.Query(ctx,
		"SELECT name, version FROM pg_available_extension_versions WHERE name = ANY($1) ORDER BY name, version", names)
	if err != nil {
		return nil, fmt.Errorf("failed to list available extension versions: %w", err)
	}
	available := make(map[string][]string, len(names))
	var name, version string
	if _, err := pgx.ForEachRow(rows, []any{&name, &version}, func() error {
		available[name] = append(available[name], version)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to list available extension versions: %w", err)
	}
	return available, nil
}

// prepareDestinationExtensions creates the source's extensions on the
// destination, or fails without creating any when the destination can't
// install all of them. It returns the plan, whose Warnings the caller should
// surface and whose Schemas the dump must not fail on.
func prepareDestinationExtensions(ctx context.Context, srcConn, dstConn *pgx.Conn) (extensionPlan, error) {
	srcExts, err := getExtensions(ctx, srcConn)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("source: %w", err)
	}
	if len(srcExts) == 0 {
		return extensionPlan{}, nil
	}

	dstExts, err := getExtensions(ctx, dstConn)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("destination: %w", err)
	}
	installed := make(map[string]pgExtension, len(dstExts))
	for _, ext := range dstExts {
		installed[ext.Name] = ext
	}
	names := make([]string, 0, len(srcExts))
	for _, ext := range srcExts {
		names = append(names, ext.Name)
	}
	available, err := getAvailableExtensionVersions(ctx, dstConn, names)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("destination: %w", err)
	}

	plan := planExtensions(srcExts, installed, available)
	if len(plan.Missing) > 0 {
		return plan, extensionsNotAvailableError(plan.Missing)
	}
	if len(plan.Create) == 0 {
		return plan, nil
	}

	// One transaction, so a failure leaves none of them behind.
	tx, err := dstConn.Begin(ctx)
	if err != nil {
		return plan, fmt.Errorf("failed to begin transaction to create extensions: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, ext := range plan.Create {
		var schemaExists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
			ext.Schema).Scan(&schemaExists); err != nil {
			return plan, fmt.Errorf("failed to check schema %s for extension %s: %w", ext.Schema, ext.Name, err)
		}
		for _, stmt := range createExtensionSQL(ext, schemaExists) {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return plan, createExtensionError(ext, err)
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return plan, fmt.Errorf("failed to commit created extensions: %w", err)
	}
	return plan, nil
}

// createExtensionError names the extension that failed. Lacking the privilege
// won't fix itself, so that is non-retryable; other errors (a lost connection,
// a lock timeout) may pass, so they are left retryable.
func createExtensionError(ext pgExtension, err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == pgerrcode.InsufficientPrivilege {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("the destination user lacks the privilege to create extension %s %s in schema %s, "+
				"install it on the destination or grant the privilege", ext.Name, ext.Version, ext.Schema),
			exceptions.ApplicationErrorTypeIrrecoverableExtensionPermissionDenied.String(), err)
	}
	return fmt.Errorf("failed to create extension %s %s in schema %s on the destination: %w",
		ext.Name, ext.Version, ext.Schema, err)
}
