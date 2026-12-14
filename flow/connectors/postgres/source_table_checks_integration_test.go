//go:build tilt

package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func TestSourceTableMetadataProbesUseOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	pgCfg := internal.GetCatalogPostgresConfigFromEnv(ctx)
	connector, err := NewPostgresConnector(ctx, nil, pgCfg)
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })

	locker, err := NewPostgresConnector(ctx, nil, pgCfg)
	require.NoError(t, err)
	t.Cleanup(func() { locker.Close() })

	schema := "only_probe_" + strings.ToLower(common.RandomString(8))
	_, err = connector.conn.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = connector.conn.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	_, err = connector.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.inh_parent (id INT PRIMARY KEY, body TEXT, secret TEXT);
		CREATE TABLE %[1]s.inh_child (extra TEXT) INHERITS (%[1]s.inh_parent);
		CREATE TABLE %[1]s.part_parent (id INT PRIMARY KEY, body TEXT) PARTITION BY RANGE (id);
		CREATE TABLE %[1]s.part_child PARTITION OF %[1]s.part_parent FOR VALUES FROM (0) TO (100);
		CREATE TABLE %[1]s."MixedCase" (id INT PRIMARY KEY, "ColA" TEXT);
		CREATE VIEW %[1]s.simple_view AS SELECT id, body FROM %[1]s.inh_parent;
		CREATE MATERIALIZED VIEW %[1]s.simple_matview AS SELECT id, body FROM %[1]s.inh_parent;
	`, schema))
	require.NoError(t, err)

	// Bound lock waits on the probe connection so a regression that locks children fails fast.
	_, err = connector.conn.Exec(ctx, "SET lock_timeout = '300ms'")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = connector.conn.Exec(context.Background(), "RESET lock_timeout")
	})

	// 1. Both ordinary inheritance and declarative partitioning must succeed when a child holds ACCESS EXCLUSIVE.
	for _, tc := range []struct {
		name         string
		parent       string
		child        string
		exclude      []string
		expectedCols []string
	}{
		{
			name:         "inheritance parent with excluded column",
			parent:       "inh_parent",
			child:        "inh_child",
			exclude:      []string{"secret"},
			expectedCols: []string{"id", "body"},
		},
		{
			name:         "partitioned parent",
			parent:       "part_parent",
			child:        "part_child",
			expectedCols: []string{"id", "body"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := locker.conn.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.Background()) }()

			_, err = tx.Exec(ctx, fmt.Sprintf("LOCK TABLE %s.%s IN ACCESS EXCLUSIVE MODE", schema, tc.child))
			require.NoError(t, err)

			// Sanity-check: without ONLY, probing the parent blocks on the child's lock.
			var dummy pgx.Row
			err = connector.conn.QueryRow(ctx, fmt.Sprintf("SELECT * FROM %s.%s LIMIT 0", schema, tc.parent)).Scan(&dummy)
			pgErr, ok := errors.AsType[*pgconn.PgError](err)
			require.True(t, ok, "expected PgError from non-ONLY probe, got %v", err)
			require.Equal(t, pgerrcode.LockNotAvailable, pgErr.Code)

			qt := &common.QualifiedTable{Namespace: schema, Table: tc.parent}
			tm := &protos.TableMapping{
				SourceTableIdentifier: schema + "." + tc.parent,
				Exclude:               tc.exclude,
			}

			require.NoError(t, connector.CheckSourceTables(ctx, []*common.QualifiedTable{qt}, []*protos.TableMapping{tm}, "", true))

			tableSchema, err := connector.getTableSchemaForTable(ctx, nil, tm, protos.TypeSystem_Q, 0, map[uint32]string{})
			require.NoError(t, err)
			colNames := make([]string, len(tableSchema.Columns))
			for i, col := range tableSchema.Columns {
				colNames[i] = col.Name
			}
			require.Equal(t, tc.expectedCols, colNames)
		})
	}

	// 2. Views, materialized views, and mixed-case quoted identifiers continue to work with ONLY.
	require.NoError(t, connector.CheckSourceTables(
		ctx,
		[]*common.QualifiedTable{
			{Namespace: schema, Table: "MixedCase"},
			{Namespace: schema, Table: "simple_view"},
			{Namespace: schema, Table: "simple_matview"},
		},
		[]*protos.TableMapping{
			{SourceTableIdentifier: schema + ".MixedCase"},
			{SourceTableIdentifier: schema + ".simple_view"},
			{SourceTableIdentifier: schema + ".simple_matview"},
		},
		"",
		true,
	))

	mixedSchema, err := connector.getTableSchemaForTable(
		ctx,
		nil,
		&protos.TableMapping{SourceTableIdentifier: schema + ".MixedCase"},
		protos.TypeSystem_Q,
		0,
		map[uint32]string{},
	)
	require.NoError(t, err)
	require.Len(t, mixedSchema.Columns, 2)
	require.Equal(t, "ColA", mixedSchema.Columns[1].Name)

	// 3. Missing tables still surface SourceTablesMissingError.
	err = connector.CheckSourceTables(
		ctx,
		[]*common.QualifiedTable{{Namespace: schema, Table: "does_not_exist"}},
		[]*protos.TableMapping{{SourceTableIdentifier: schema + ".does_not_exist"}},
		"",
		true,
	)
	missingErr, ok := errors.AsType[*common.SourceTablesMissingError](err)
	require.True(t, ok, "expected SourceTablesMissingError, got %v", err)
	require.Equal(t, []common.QualifiedTable{{Namespace: schema, Table: "does_not_exist"}}, missingErr.Tables)

	// 4. A role with SELECT granted only on the parent (not the child) still passes CheckSourceTables.
	roleName := "only_role_" + strings.ToLower(common.RandomString(8))
	_, err = connector.conn.Exec(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD 'secret'", roleName))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = connector.conn.Exec(
			context.Background(),
			fmt.Sprintf("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA %s FROM %s", schema, roleName),
		)
		_, _ = connector.conn.Exec(
			context.Background(),
			fmt.Sprintf("REVOKE USAGE ON SCHEMA %s FROM %s", schema, roleName),
		)
		_, _ = connector.conn.Exec(context.Background(), "DROP ROLE IF EXISTS "+roleName)
	})
	_, err = connector.conn.Exec(ctx, fmt.Sprintf("GRANT USAGE ON SCHEMA %s TO %s", schema, roleName))
	require.NoError(t, err)
	_, err = connector.conn.Exec(ctx, fmt.Sprintf("GRANT SELECT ON TABLE %s.inh_parent TO %s", schema, roleName))
	require.NoError(t, err)

	roleCfg := proto.CloneOf(pgCfg)
	roleCfg.User = roleName
	roleCfg.Password = "secret"
	roleConn, err := NewPostgresConnector(ctx, nil, roleCfg)
	require.NoError(t, err)
	t.Cleanup(func() { roleConn.Close() })

	require.NoError(t, roleConn.CheckSourceTables(
		ctx,
		[]*common.QualifiedTable{{Namespace: schema, Table: "inh_parent"}},
		[]*protos.TableMapping{{SourceTableIdentifier: schema + ".inh_parent"}},
		"",
		true,
	))
}
