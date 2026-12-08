package testutil

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// CreatePostgresTestSchema drops and recreates schemaName, and drops it again on cleanup.
func CreatePostgresTestSchema(t *testing.T, conn *pgx.Conn, schemaName string) {
	t.Helper()
	quoted := common.QuoteIdentifier(schemaName)
	_, err := conn.Exec(t.Context(), "DROP SCHEMA IF EXISTS "+quoted+" CASCADE")
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "CREATE SCHEMA "+quoted)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+quoted+" CASCADE"); err != nil {
			t.Logf("drop test schema %s failed: %v", schemaName, err)
		}
	})
}

// PostgresTestSchemaName returns mnemonic with a random lowercase suffix.
func PostgresTestSchemaName(mnemonic string) string {
	return mnemonic + "_" + strings.ToLower(common.RandomString(8))
}
