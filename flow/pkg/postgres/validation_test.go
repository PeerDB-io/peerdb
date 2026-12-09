package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsYugabyteVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		version string
		want    bool
	}{
		{
			name:    "Yugabyte example 1",
			version: "PostgreSQL 15.11.0-YB-2025.2.2.1-b0 on x86_64-pc-linux-gnu, YugabyteDB, 64-bit",
			want:    true,
		},
		{
			name: "Yugabyte example 2",
			version: "PostgreSQL 15.12-YB-2025.2.2.2-b0 on x86_64-pc-linux-gnu, compiled by clang version 19.1.0 " +
				"(https://github.com/yugabyte/llvm-project.git a2a6b655e14e7fa1fcf1011a6cb29cb8575249c0), 64-bit",
			want: true,
		},
		{
			name: "Yugabyte example 3",
			version: "PostgreSQL 16-YB-2025.2.2.2-customer-build on x86_64-pc-linux-gnu, compiled by clang version 19.1.0 " +
				"(https://github.com/yugabyte/llvm-project.git a2a6b655e14e7fa1fcf1011a6cb29cb8575249c0), 64-bit",
			want: true,
		},
		{
			name:    "Generic Postgres",
			version: "PostgreSQL 15.12 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, IsYugabyteVersion(tt.version))
		})
	}
}

func TestCheckWalLevel(t *testing.T) {
	t.Parallel()
	const (
		pg17 int32 = 170000
		pg18 int32 = 180000
	)

	for _, tc := range []struct {
		name              string
		walLevel          string
		effectiveWalLevel string
		expectedErr       string
		version           int32
		inRecovery        bool
	}{
		{name: "pg17 primary logical", version: pg17, walLevel: "logical"},
		{name: "pg17 primary replica", version: pg17, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg18 primary replica", version: pg18, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg18 standby logical", version: pg18, inRecovery: true, walLevel: "logical"},
		{name: "pg18 standby replica", version: pg18, inRecovery: true, walLevel: "replica", expectedErr: "wal_level is not logical"},
		{name: "pg19 primary logical", version: postgres19, walLevel: "logical"},
		{name: "pg19 primary replica", version: postgres19, walLevel: "replica"},
		{
			name: "pg19 primary minimal", version: postgres19, walLevel: "minimal",
			expectedErr: `wal_level is "minimal", must be replica or logical`,
		},
		{
			name: "pg19 standby effective logical", version: postgres19, inRecovery: true,
			walLevel: "replica", effectiveWalLevel: "logical",
		},
		{
			name: "pg19 standby effective replica", version: postgres19, inRecovery: true,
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
