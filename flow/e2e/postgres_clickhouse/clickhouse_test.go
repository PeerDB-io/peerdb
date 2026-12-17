//go:build tilt

package postgres_clickhouse

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/e2eshared"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
)

func TestPeerFlowE2ETestSuitePG_CH(t *testing.T) {
	e2eshared.RunSuite(t, e2e.SetupClickHouseSuite(t, false, func(t *testing.T) (*e2e.PostgresSource, string, error) {
		t.Helper()
		suffix := "pgch_" + strings.ToLower(common.RandomString(8))
		source, err := e2e.SetupPostgres(t, suffix)
		return source, suffix, err
	}))
}

func TestPeerFlowE2ETestSuitePG_CH_Cluster(t *testing.T) {
	e2eshared.RunSuite(t, e2e.SetupClickHouseSuite(t, true, func(t *testing.T) (*e2e.PostgresSource, string, error) {
		t.Helper()
		suffix := "pgchcl_" + strings.ToLower(common.RandomString(8))
		source, err := e2e.SetupPostgres(t, suffix)
		return source, suffix, err
	}))
}

// From PG19 a primary with wal_level=replica enables logical decoding when the first logical
// slot is created, so mirrors are accepted. Earlier versions must keep rejecting it.
func TestPG_CH_WalLevelReplica(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	suffix := "pgwal_" + strings.ToLower(common.RandomString(8))
	source, peer := e2e.SetupPostgresTestContainerSource(t, suffix, "-c", "wal_level=replica")
	s := e2e.SetupClickHouseSuite(t, false, func(*testing.T) (*e2e.PostgresSource, string, error) {
		return source, suffix, nil
	})(t)
	t.Cleanup(func() { s.Teardown(context.Background()) })

	srcTable := e2e.AttachSchema(s, "wal_replica")
	require.NoError(t, source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, val TEXT)", srcTable)))
	require.NoError(t, source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, 'snapshot')", srcTable)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, "wal_replica"),
		TableNameMapping: map[string]string{srcTable: "wal_replica"},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.SourceName = peer.Name
	flowConnConfig.DoInitialSnapshot = true

	version, err := source.MajorVersion(ctx)
	require.NoError(t, err)
	client, err := e2e.NewApiClient()
	require.NoError(t, err)
	_, err = client.ValidateCDCMirror(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	if version < pkg_pg.POSTGRES_19 {
		st, ok := status.FromError(err)
		require.True(t, ok)
		require.Equal(t, codes.FailedPrecondition, st.Code())
		require.Equal(t, "failed to validate source connector "+peer.Name+
			": failed to check replication permissions: wal_level is not logical", st.Message())
		return
	}
	require.NoError(t, err)

	var effectiveWalLevel string
	require.NoError(t, source.Conn().QueryRow(ctx, "SHOW effective_wal_level").Scan(&effectiveWalLevel))
	require.Equal(t, "replica", effectiveWalLevel)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	e2e.EnvWaitForEqualTablesWithNames(env, s, "snapshot", "wal_replica", "wal_replica", "id,val")

	// creating the slot switched logical decoding on
	require.NoError(t, source.Conn().QueryRow(ctx, "SHOW effective_wal_level").Scan(&effectiveWalLevel))
	require.Equal(t, "logical", effectiveWalLevel)

	e2e.EnvNoError(t, env, source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (2, 'cdc')", srcTable)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "cdc", "wal_replica", "wal_replica", "id,val")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}
