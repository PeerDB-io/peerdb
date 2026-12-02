package connpostgres

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// The connectors below have no database connection: pgVersion is preset so MajorVersion
// does not query, and each case returns before any check that would need the connection.
func TestValidateMirrorDestinationRequiresPG15(t *testing.T) {
	// The automated schema dump skips the table checks that follow the version check,
	// which lets the passing case run without a connection.
	dumpEnv := map[string]string{"PEERDB_PG_AUTOMATED_SCHEMA_DUMP": "true"}

	t.Run("PG 14 is rejected", func(t *testing.T) {
		c := &PostgresConnector{pgVersion: shared.POSTGRES_14}
		err := c.ValidateMirrorDestination(t.Context(), &protos.FlowConnectionConfigsCore{
			System: protos.TypeSystem_PG,
			Env:    dumpEnv,
		}, nil)
		require.ErrorContains(t, err, "destination Postgres version 14 is not supported")
		require.ErrorContains(t, err, "Postgres 15 or later is required")
	})

	t.Run("PG 15 and later pass", func(t *testing.T) {
		for _, version := range []shared.PGVersion{shared.POSTGRES_15, shared.POSTGRES_17} {
			c := &PostgresConnector{pgVersion: version}
			require.NoError(t, c.ValidateMirrorDestination(t.Context(), &protos.FlowConnectionConfigsCore{
				System: protos.TypeSystem_PG,
				Env:    dumpEnv,
			}, nil))
		}
	})

	t.Run("resync of a PG 14 destination is allowed", func(t *testing.T) {
		// Existing mirrors on older destinations must stay resyncable.
		c := &PostgresConnector{pgVersion: shared.POSTGRES_14}
		require.NoError(t, c.ValidateMirrorDestination(t.Context(), &protos.FlowConnectionConfigsCore{
			Resync: true,
		}, nil))
	})
}
