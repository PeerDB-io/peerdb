package connpostgres

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

func TestCreateExtensionSQL(t *testing.T) {
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "ext"`,
		`CREATE EXTENSION IF NOT EXISTS "hstore" WITH SCHEMA "ext" VERSION '1.8'`,
	}, createExtensionSQL(pgExtension{Name: "hstore", Schema: "ext", Version: "1.8"}, false))
	require.Equal(t, []string{
		`CREATE EXTENSION IF NOT EXISTS "hstore" WITH SCHEMA "public" VERSION '1.8'`,
	}, createExtensionSQL(pgExtension{Name: "hstore", Schema: "public", Version: "1.8"}, true))

	// Names are identifiers and the version a literal; neither may break out of its quotes.
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "My ""Ext"""`,
		`CREATE EXTENSION IF NOT EXISTS "x""y" WITH SCHEMA "My ""Ext""" VERSION 'a''b'`,
	}, createExtensionSQL(pgExtension{Name: `x"y`, Schema: `My "Ext"`, Version: `a'b`}, false))
	require.Equal(t, `CREATE EXTENSION IF NOT EXISTS "x" WITH SCHEMA "s" VERSION  E'1\\0'`,
		createExtensionSQL(pgExtension{Name: "x", Schema: "s", Version: `1\0`}, true)[0])
}

func TestPlanExtensions(t *testing.T) {
	hstore := pgExtension{Name: "hstore", Schema: "ext", Version: "1.8"}
	citext := pgExtension{Name: "citext", Schema: "public", Version: "1.6"}
	postgis := pgExtension{Name: "postgis", Schema: "public", Version: "3.5.3"}
	vector := pgExtension{Name: "vector", Schema: "public", Version: "0.8.0"}
	available := map[string][]string{
		"hstore": {"1.7", "1.8"},
		"citext": {"1.6", "1.8"},
		"vector": {"0.7.0", "0.8.1"},
	}

	t.Run("creates what the destination can install", func(t *testing.T) {
		plan := planExtensions([]pgExtension{hstore, citext}, nil, available)
		require.Equal(t, []pgExtension{citext, hstore}, plan.Create)
		require.Empty(t, plan.Missing)
		require.Empty(t, plan.Warnings)
		require.Equal(t, []string{"ext", "public"}, plan.Schemas)
	})

	t.Run("lists every extension the destination can't install", func(t *testing.T) {
		plan := planExtensions([]pgExtension{hstore, postgis, vector}, nil, available)
		require.Equal(t, []missingExtension{
			{pgExtension: postgis},
			{pgExtension: vector, AvailableVersions: []string{"0.7.0", "0.8.1"}},
		}, plan.Missing)
		require.Equal(t, []pgExtension{hstore}, plan.Create)
	})

	t.Run("leaves an installed extension alone, warning when it differs", func(t *testing.T) {
		installed := map[string]pgExtension{
			// installed at a version the destination no longer offers: still not missing
			"hstore": {Name: "hstore", Schema: "ext", Version: "1.4"},
			"citext": {Name: "citext", Schema: "other", Version: "1.6"},
			"vector": {Name: "vector", Schema: "public", Version: "0.8.0"},
		}
		plan := planExtensions([]pgExtension{hstore, citext, vector}, installed, available)
		require.Empty(t, plan.Create)
		require.Empty(t, plan.Missing)
		require.Equal(t, []string{
			"extension citext is in schema public on the source but in schema other on the destination",
			"extension hstore is at version 1.8 on the source but at version 1.4 on the destination",
		}, plan.Warnings)
		// citext's schema on the source isn't where the destination has it, so it isn't known to exist
		require.Equal(t, []string{"ext", "public"}, plan.Schemas)
	})
}

func TestSortExtensionsByDependency(t *testing.T) {
	names := func(exts []pgExtension) []string {
		out := make([]string, 0, len(exts))
		for _, ext := range exts {
			out = append(out, ext.Name)
		}
		return out
	}

	// earthdistance sorts before cube by name but requires it; plpgsql isn't listed.
	require.Equal(t, []string{"cube", "earthdistance", "hstore", "postgis", "postgis_topology"},
		names(sortExtensionsByDependency([]pgExtension{
			{Name: "postgis_topology", Requires: []string{"postgis"}},
			{Name: "earthdistance", Requires: []string{"cube"}},
			{Name: "hstore"},
			{Name: "postgis", Requires: []string{"plpgsql"}},
			{Name: "cube"},
		})))

	// a cycle can't be satisfied, but nothing is dropped
	require.ElementsMatch(t, []string{"a", "b", "c"}, names(sortExtensionsByDependency([]pgExtension{
		{Name: "a", Requires: []string{"b"}},
		{Name: "b", Requires: []string{"a"}},
		{Name: "c"},
	})))
}

func TestExtensionsNotAvailableError(t *testing.T) {
	err := extensionsNotAvailableError([]missingExtension{
		{pgExtension: pgExtension{Name: "postgis", Schema: "public", Version: "3.5.3"}},
		{pgExtension: pgExtension{Name: "vector", Schema: "public", Version: "0.8.0"}, AvailableVersions: []string{"0.7.0", "0.8.1"}},
	})
	appErr, ok := errors.AsType[*temporal.ApplicationError](err)
	require.True(t, ok)
	require.True(t, appErr.NonRetryable())
	require.Equal(t, exceptions.ApplicationErrorTypeIrrecoverableExtensionNotAvailable.String(), appErr.Type())
	require.Contains(t, appErr.Message(),
		"postgis 3.5.3 (not available); vector 0.8.0 (available versions: 0.7.0, 0.8.1)")
}

func TestCreateExtensionError(t *testing.T) {
	ext := pgExtension{Name: "hstore", Schema: "ext", Version: "1.8"}

	denied := createExtensionError(ext, &pgconn.PgError{
		Code: pgerrcode.InsufficientPrivilege, Message: `permission denied to create extension "hstore"`,
	})
	appErr, ok := errors.AsType[*temporal.ApplicationError](denied)
	require.True(t, ok)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, denied.Error(), "create extension hstore 1.8 in schema ext")
	_, ok = errors.AsType[*pgconn.PgError](denied)
	require.True(t, ok, "the cause is kept for classification")

	// anything else may be transient, so it stays retryable
	other := createExtensionError(ext, errors.New("conn closed"))
	_, ok = errors.AsType[*temporal.ApplicationError](other)
	require.False(t, ok)
	require.Contains(t, other.Error(), "create extension hstore 1.8 in schema ext")
}

func TestNewDumpFilter(t *testing.T) {
	in := strings.Join([]string{
		"SET transaction_timeout = 0;",
		"CREATE SCHEMA app;",
		"CREATE SCHEMA ext;",
		`CREATE SCHEMA "My Ext";`,
		"CREATE SCHEMA ext_other;",
		"-- CREATE SCHEMA ext;",
		"CREATE EXTENSION IF NOT EXISTS hstore WITH SCHEMA ext;",
		"",
	}, "\n")
	var out bytes.Buffer
	require.NoError(t, newDumpFilter([]string{"ext", "My Ext"})(t.Context(), strings.NewReader(in), &out))
	require.Equal(t, strings.Join([]string{
		"CREATE SCHEMA app;",
		`CREATE SCHEMA IF NOT EXISTS "ext";`,
		`CREATE SCHEMA IF NOT EXISTS "My Ext";`,
		"CREATE SCHEMA ext_other;",
		"-- CREATE SCHEMA ext;",
		"CREATE EXTENSION IF NOT EXISTS hstore WITH SCHEMA ext;",
		"",
	}, "\n"), out.String())
}
