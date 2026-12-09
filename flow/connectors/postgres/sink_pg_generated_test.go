//go:build tilt

package connpostgres

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TestCopyIntoGeneratedColumns copies a source table with a generated column, the way the initial load of a
// Postgres to Postgres mirror does. A destination that generates the column too computes it, as COPY can't write
// it; a destination where it's a plain column gets the source's values.
func TestCopyIntoGeneratedColumns(t *testing.T) {
	ctx := t.Context()
	source, schemaName := setupDB(t, "copy_generated")
	defer source.Close()
	defer teardownDB(t, source.conn, schemaName)
	schema := common.QuoteIdentifier(schemaName)
	_, err := source.conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s.src(id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED);
		INSERT INTO %[1]s.src(id, a) VALUES (1, 1), (2, 5);
		CREATE TABLE %[1]s.dst_generated(id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED);
		CREATE TABLE %[1]s.dst_plain(id int PRIMARY KEY, a int, g int)`, schema))
	require.NoError(t, err)

	destination, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer destination.Close()

	for _, table := range []string{"dst_generated", "dst_plain"} {
		t.Run(table, func(t *testing.T) {
			read, write := NewPgCopyPipe()
			qe, err := source.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "test flow", "test part")
			require.NoError(t, err)
			pulled := make(chan error, 1)
			go func() {
				_, _, err := qe.ExecuteQueryIntoSink(ctx, write, fmt.Sprintf("SELECT * FROM %s.src", schema))
				write.Close(err)
				pulled <- err
			}()

			tx, err := destination.conn.Begin(ctx)
			require.NoError(t, err)
			copied, err := read.CopyInto(ctx, destination, tx, pgx.Identifier{schemaName, table})
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			require.NoError(t, <-pulled)
			require.Equal(t, int64(2), copied)

			var got string
			require.NoError(t, destination.conn.QueryRow(ctx, fmt.Sprintf(
				"SELECT string_agg(id || ':' || a || ':' || g, ' ' ORDER BY id) FROM %s.%s", schema, table)).Scan(&got))
			require.Equal(t, "1:1:2 2:5:10", got)
		})
	}
}
