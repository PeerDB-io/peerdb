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

func TestCheckWalLevel(t *testing.T) {
	t.Parallel()
	const pg18 shared.PGVersion = 180000

	for _, tc := range []struct {
		name              string
		walLevel          string
		effectiveWalLevel string
		expectedErr       string
		version           shared.PGVersion
		inRecovery        bool
	}{
		{name: "pg17 primary logical", version: shared.POSTGRES_17, walLevel: "logical"},
		{name: "pg17 primary replica", version: shared.POSTGRES_17, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg18 primary replica", version: pg18, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg18 standby logical", version: pg18, inRecovery: true, walLevel: "logical"},
		{name: "pg18 standby replica", version: pg18, inRecovery: true, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg19 primary logical", version: shared.POSTGRES_19, walLevel: "logical"},
		{name: "pg19 primary replica", version: shared.POSTGRES_19, walLevel: "replica"},
		{
			name: "pg19 primary minimal", version: shared.POSTGRES_19, walLevel: "minimal",
			expectedErr: `wal_level is "minimal", must be replica or logical`,
		},
		{
			name: "pg19 standby effective logical", version: shared.POSTGRES_19, inRecovery: true,
			walLevel: "replica", effectiveWalLevel: "logical",
		},
		{
			name: "pg19 standby effective replica", version: shared.POSTGRES_19, inRecovery: true,
			walLevel: "logical", effectiveWalLevel: "replica",
			expectedErr: `effective_wal_level is "replica" on the standby, logical decoding must be enabled on the primary`,
		},
		{name: "pg20 primary replica", version: 200000, walLevel: "replica"},
		{
			name: "pg20 primary unknown level", version: 200000, walLevel: "future",
			expectedErr: `wal_level is "future", must be replica or logical`,
		},
		{
			name: "pg20 standby unknown level", version: 200000, inRecovery: true,
			walLevel: "future", effectiveWalLevel: "logical",
			expectedErr: `wal_level is "future", must be replica or logical`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := checkWalLevel(tc.version, tc.inRecovery, tc.walLevel, tc.effectiveWalLevel)
			if tc.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.expectedErr)
			}
		})
	}
}
