//go:build tilt

package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// createScratchDatabase creates a database on the server of cfg, dropped when
// the test ends, and returns a config and a connection for it.
func createScratchDatabase(t *testing.T, cfg *protos.PostgresConfig, name string) (*protos.PostgresConfig, *pgx.Conn) {
	t.Helper()
	connString := func(db string) string {
		return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s", cfg.Host, cfg.Port, cfg.User, cfg.Password, db)
	}
	admin, err := pgx.Connect(t.Context(), connString(cfg.Database))
	require.NoError(t, err)
	defer admin.Close(t.Context())
	_, err = admin.Exec(t.Context(), "CREATE DATABASE "+common.QuoteIdentifier(name))
	require.NoError(t, err)

	conn, err := pgx.Connect(t.Context(), connString(name))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn.Close(ctx)
		admin, err := pgx.Connect(ctx, connString(cfg.Database))
		if err != nil {
			t.Logf("failed to connect to drop database %s: %v", name, err)
			return
		}
		defer admin.Close(ctx)
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+common.QuoteIdentifier(name)+" WITH (FORCE)"); err != nil {
			t.Logf("failed to drop database %s: %v", name, err)
		}
	})

	dbCfg := proto.CloneOf(cfg)
	dbCfg.Database = name
	return dbCfg, conn
}

// The source is on the ancillary Postgres and the destination on the catalog,
// which, unlike the ancillary one, has no postgis.
func setupExtensionDatabases(t *testing.T) (*protos.PostgresConfig, *pgx.Conn, *protos.PostgresConfig, *pgx.Conn) {
	t.Helper()
	suffix := strings.ToLower(common.RandomString(8))
	srcCfg, srcConn := createScratchDatabase(t, internal.GetAncillaryPostgresConfigFromEnv(), "pgdump_ext_src_"+suffix)
	dstCfg, dstConn := createScratchDatabase(t, internal.GetCatalogPostgresConfigFromEnv(t.Context()), "pgdump_ext_dst_"+suffix)
	return srcCfg, srcConn, dstCfg, dstConn
}

func TestRunPgDumpSchemaCreatesExtensions(t *testing.T) {
	srcCfg, srcConn, dstCfg, dstConn := setupExtensionDatabases(t)
	ctx := t.Context()

	// hstore in a schema whose name needs quoting, citext below the default
	// version, earthdistance before cube by name although it requires it, and
	// columns that depend on them.
	_, err := srcConn.Exec(ctx, `
		CREATE SCHEMA "Ext Schema";
		CREATE EXTENSION hstore WITH SCHEMA "Ext Schema";
		CREATE EXTENSION citext WITH SCHEMA public VERSION '1.6';
		CREATE SCHEMA geo;
		CREATE EXTENSION cube WITH SCHEMA geo;
		CREATE EXTENSION earthdistance WITH SCHEMA geo;
		CREATE SCHEMA app;
		CREATE TABLE app.t (id int PRIMARY KEY, attrs "Ext Schema".hstore, email citext, point geo.earth)`)
	require.NoError(t, err)
	srcExts, err := getExtensions(ctx, srcConn)
	require.NoError(t, err)
	require.Len(t, srcExts, 4)

	result, err := RunPgDumpSchema(ctx, srcCfg, dstCfg)
	require.NoError(t, err)
	// in particular, no "schema already exists" for the extension schemas the dump also creates
	require.Empty(t, result.IgnoredErrors)
	require.Empty(t, result.ExtensionWarnings)

	dstExts, err := getExtensions(ctx, dstConn)
	require.NoError(t, err)
	require.Equal(t, srcExts, dstExts, "the destination's extensions should match the source's name, schema and version")

	var columnTypes string
	require.NoError(t, dstConn.QueryRow(ctx, `
		SELECT string_agg(format_type(atttypid, atttypmod), ', ' ORDER BY attnum)
		FROM pg_attribute WHERE attrelid = 'app.t'::regclass AND attnum > 0`).Scan(&columnTypes))
	require.Equal(t, `integer, "Ext Schema".hstore, citext, geo.earth`, columnTypes)

	// A retry finds everything in place: nothing to create, nothing to warn about.
	plan, err := createSourceExtensionsOnDestination(ctx, srcCfg, dstCfg)
	require.NoError(t, err)
	require.Empty(t, plan.Create)
	require.Empty(t, plan.Warnings)
}

func TestRunPgDumpSchemaKeepsInstalledExtensionVersion(t *testing.T) {
	srcCfg, srcConn, dstCfg, dstConn := setupExtensionDatabases(t)
	ctx := t.Context()

	_, err := srcConn.Exec(ctx, "CREATE EXTENSION hstore VERSION '1.8'; CREATE TABLE t (id int PRIMARY KEY, h hstore)")
	require.NoError(t, err)
	_, err = dstConn.Exec(ctx, "CREATE EXTENSION hstore VERSION '1.7'")
	require.NoError(t, err)

	result, err := RunPgDumpSchema(ctx, srcCfg, dstCfg)
	require.NoError(t, err)
	require.Equal(t, []string{"extension hstore is at version 1.8 on the source but at version 1.7 on the destination"},
		result.ExtensionWarnings)

	var version string
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT extversion FROM pg_extension WHERE extname = 'hstore'").Scan(&version))
	require.Equal(t, "1.7", version, "an installed extension must not be altered")
	var tableExists bool
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT to_regclass('public.t') IS NOT NULL").Scan(&tableExists))
	require.True(t, tableExists)
}

func TestRunPgDumpSchemaFailsOnUnavailableExtension(t *testing.T) {
	srcCfg, srcConn, dstCfg, dstConn := setupExtensionDatabases(t)
	ctx := t.Context()

	_, err := srcConn.Exec(ctx, `
		CREATE EXTENSION hstore;
		CREATE EXTENSION postgis;
		CREATE TABLE places (id int PRIMARY KEY, attrs hstore, location geometry)`)
	require.NoError(t, err)
	var postgisVersion string
	require.NoError(t, srcConn.QueryRow(ctx, "SELECT extversion FROM pg_extension WHERE extname = 'postgis'").Scan(&postgisVersion))

	_, err = RunPgDumpSchema(ctx, srcCfg, dstCfg)
	require.Error(t, err)
	appErr, ok := errors.AsType[*temporal.ApplicationError](err)
	require.True(t, ok, "expected an ApplicationError, got %v", err)
	require.True(t, appErr.NonRetryable())
	require.Equal(t, exceptions.ApplicationErrorTypeIrrecoverableExtensionNotAvailable.String(), appErr.Type())
	require.Contains(t, err.Error(), "postgis "+postgisVersion+" (not available)")
	require.NotContains(t, err.Error(), "hstore")

	// Nothing was applied: not hstore, which could have been, nor the dump.
	var count int
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT count(*) FROM pg_extension WHERE extname <> 'plpgsql'").Scan(&count))
	require.Zero(t, count)
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT count(*) FROM pg_class WHERE relname = 'places'").Scan(&count))
	require.Zero(t, count)
}

func TestRunPgDumpSchemaFailsWithoutPrivilegeToCreateExtension(t *testing.T) {
	srcCfg, srcConn, dstCfg, dstConn := setupExtensionDatabases(t)
	ctx := t.Context()

	// hstore is trusted, so any user with CREATE on the database may create it;
	// pageinspect needs a superuser.
	_, err := srcConn.Exec(ctx, "CREATE EXTENSION hstore; CREATE EXTENSION pageinspect")
	require.NoError(t, err)

	role := "pgdump_ext_" + strings.ToLower(common.RandomString(8))
	_, err = dstConn.Exec(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'pw'; GRANT CREATE ON DATABASE %s TO %[1]s",
		role, common.QuoteIdentifier(dstCfg.Database)))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// the database (and with it the grant) is dropped by an earlier-registered cleanup, which runs later
		if _, err := dstConn.Exec(ctx, "REVOKE ALL ON DATABASE "+common.QuoteIdentifier(dstCfg.Database)+" FROM "+role+
			"; DROP ROLE "+role); err != nil {
			t.Logf("failed to drop role %s: %v", role, err)
		}
	})
	dstCfg.User = role
	dstCfg.Password = "pw"

	_, err = RunPgDumpSchema(ctx, srcCfg, dstCfg)
	require.Error(t, err)
	appErr, ok := errors.AsType[*temporal.ApplicationError](err)
	require.True(t, ok, "expected an ApplicationError, got %v", err)
	require.True(t, appErr.NonRetryable())
	require.Equal(t, exceptions.ApplicationErrorTypeIrrecoverableExtensionPermissionDenied.String(), appErr.Type())
	require.Contains(t, err.Error(), "lacks the privilege to create extension pageinspect")

	// hstore was created first, in the same transaction, so it is gone too
	var count int
	require.NoError(t, dstConn.QueryRow(ctx, "SELECT count(*) FROM pg_extension WHERE extname <> 'plpgsql'").Scan(&count))
	require.Zero(t, count)
}
