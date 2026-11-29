//go:build tilt

package connpostgres

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// On Postgres 18+, a REPLICA IDENTITY FULL table with a generated column that the publication does not
// publish makes Postgres reject UPDATE and DELETE on it, so CDC validation must reject such tables.
// Older versions allow these writes, so validation must let them through there.
func TestCheckSourceTablesReplicaIdentityFullGeneratedColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	t.Cleanup(func() { connector.Close() })
	pgVersion, err := connector.MajorVersion(ctx)
	require.NoError(t, err)
	pg18 := pgVersion >= shared.POSTGRES_18

	schema := createSchema(t, connector.conn)
	exec := func(t *testing.T, sql string) {
		t.Helper()
		_, err := connector.conn.Exec(ctx, strings.ReplaceAll(sql, "$schema", schema))
		require.NoError(t, err)
	}
	check := func(pubName string, tables ...string) error {
		qualified := make([]*common.QualifiedTable, 0, len(tables))
		mappings := make([]*protos.TableMapping, 0, len(tables))
		for _, table := range tables {
			qualified = append(qualified, &common.QualifiedTable{Namespace: schema, Table: table})
			mappings = append(mappings, &protos.TableMapping{SourceTableIdentifier: schema + "." + table})
		}
		return connector.CheckSourceTables(ctx, qualified, mappings, pubName, false)
	}
	requireRejected := func(t *testing.T, err error, offenders ...string) {
		t.Helper()
		require.ErrorContains(t, err, "REPLICA IDENTITY FULL must not have generated columns")
		require.ErrorContains(t, err, "REPLICA IDENTITY DEFAULT")
		for _, offender := range offenders {
			require.ErrorContains(t, err, strings.ReplaceAll(offender, "$schema", schema))
		}
	}

	exec(t, `CREATE TABLE $schema.full_stored (id int PRIMARY KEY, a int, s int GENERATED ALWAYS AS (a * 2) STORED);
		ALTER TABLE $schema.full_stored REPLICA IDENTITY FULL`)
	exec(t, `CREATE TABLE $schema.full_plain (id int PRIMARY KEY, a int);
		ALTER TABLE $schema.full_plain REPLICA IDENTITY FULL`)
	exec(t, `CREATE TABLE $schema.default_stored (id int PRIMARY KEY, a int, s int GENERATED ALWAYS AS (a * 2) STORED)`)

	t.Run("RI FULL without generated columns passes", func(t *testing.T) {
		require.NoError(t, check("", "full_plain"))
	})
	t.Run("RI DEFAULT with generated column passes", func(t *testing.T) {
		require.NoError(t, check("", "default_stored"))
	})
	t.Run("snapshot-only mirror passes", func(t *testing.T) {
		qt := &common.QualifiedTable{Namespace: schema, Table: "full_stored"}
		require.NoError(t, connector.CheckSourceTables(ctx, []*common.QualifiedTable{qt},
			[]*protos.TableMapping{{SourceTableIdentifier: qt.String()}}, "", true))
	})

	if !pg18 {
		t.Run("RI FULL with stored generated column passes before PG18", func(t *testing.T) {
			require.NoError(t, check("", "full_stored", "full_plain"))
		})
		return
	}

	exec(t, `CREATE TABLE $schema.full_virtual (id int PRIMARY KEY, a int, v int GENERATED ALWAYS AS (a * 3) VIRTUAL);
		ALTER TABLE $schema.full_virtual REPLICA IDENTITY FULL`)
	exec(t, `CREATE TABLE $schema.default_virtual (id int PRIMARY KEY, a int, v int GENERATED ALWAYS AS (a * 3) VIRTUAL)`)

	t.Run("RI FULL with stored generated column is rejected", func(t *testing.T) {
		err := check("", "full_plain", "full_stored")
		requireRejected(t, err, "$schema.full_stored: s")
		require.NotContains(t, err.Error(), "full_plain")
	})
	t.Run("RI FULL with virtual generated column is rejected", func(t *testing.T) {
		requireRejected(t, check("", "full_virtual"), "$schema.full_virtual: v")
	})
	t.Run("RI DEFAULT with virtual generated column passes", func(t *testing.T) {
		require.NoError(t, check("", "default_virtual"))
	})
	t.Run("RI FULL partition of a mirrored partitioned table is rejected", func(t *testing.T) {
		exec(t, `CREATE TABLE $schema.parted (id int, a int, s int GENERATED ALWAYS AS (a * 2) STORED, PRIMARY KEY (id))
				PARTITION BY RANGE (id);
			CREATE TABLE $schema.parted_1 PARTITION OF $schema.parted FOR VALUES FROM (0) TO (100);
			CREATE TABLE $schema.parted_2 PARTITION OF $schema.parted FOR VALUES FROM (100) TO (200);
			ALTER TABLE $schema.parted_2 REPLICA IDENTITY FULL`)
		err := check("", "parted")
		requireRejected(t, err, "$schema.parted_2 (descendant of $schema.parted): s")
		require.NotContains(t, err.Error(), "parted_1")
	})
	t.Run("publication publishing stored generated columns only rejects virtual ones", func(t *testing.T) {
		pubName := "pub_gencols_" + strings.ToLower(common.RandomString(6))
		exec(t, fmt.Sprintf(`CREATE PUBLICATION %s FOR TABLE $schema.full_stored, $schema.full_virtual
			WITH (publish_generated_columns = stored)`, pubName))
		t.Cleanup(func() { _, _ = connector.conn.Exec(ctx, "DROP PUBLICATION IF EXISTS "+pubName) })

		require.NoError(t, check(pubName, "full_stored"))
		err := check(pubName, "full_stored", "full_virtual")
		requireRejected(t, err, "$schema.full_virtual: v")
		require.NotContains(t, err.Error(), "full_stored")
	})
}
