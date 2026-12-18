//go:build tilt

package utils

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func testPostgresPeer(name string, host string) *protos.Peer {
	return &protos.Peer{
		Name: name,
		Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{
			PostgresConfig: &protos.PostgresConfig{Host: host, Port: 5432, User: "u", Database: "d"},
		},
	}
}

func testSnowflakePeer(name string) *protos.Peer {
	return &protos.Peer{
		Name: name,
		Type: protos.DBType_SNOWFLAKE,
		Config: &protos.Peer_SnowflakeConfig{
			SnowflakeConfig: &protos.SnowflakeConfig{AccountId: "acc", Username: "u", Database: "d"},
		},
	}
}

func catalogPeer(t *testing.T, pool shared.CatalogPool, name string) (protos.DBType, []byte) {
	t.Helper()
	var peerType int32
	var options []byte
	require.NoError(t, pool.QueryRow(t.Context(),
		"SELECT type, options FROM peers WHERE name = $1", name).Scan(&peerType, &options))
	return protos.DBType(peerType), options
}

func TestCreatePeerNoValidate_UpdateKeepsPeerType(t *testing.T) {
	pool, err := internal.GetCatalogConnectionPoolFromEnv(t.Context())
	require.NoError(t, err)

	name := fmt.Sprintf("peers_test_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = pool.Exec(t.Context(), "DELETE FROM peers WHERE name = $1", name)
	})

	res, err := CreatePeerNoValidate(t.Context(), pool, testPostgresPeer(name, "first"), true)
	require.NoError(t, err)
	require.Equal(t, protos.CreatePeerStatus_CREATED, res.Status, res.Message)
	_, firstOptions := catalogPeer(t, pool, name)

	t.Run("a peer of another type does not replace it", func(t *testing.T) {
		res, err := CreatePeerNoValidate(t.Context(), pool, testSnowflakePeer(name), true)
		require.NoError(t, err)
		require.Equal(t, protos.CreatePeerStatus_FAILED, res.Status)
		require.Contains(t, res.Message, "already exists")

		peerType, options := catalogPeer(t, pool, name)
		require.Equal(t, protos.DBType_POSTGRES, peerType)
		require.Equal(t, firstOptions, options)
	})

	t.Run("a peer of the same type is still updated", func(t *testing.T) {
		res, err := CreatePeerNoValidate(t.Context(), pool, testPostgresPeer(name, "second"), true)
		require.NoError(t, err)
		require.Equal(t, protos.CreatePeerStatus_CREATED, res.Status, res.Message)

		peerType, options := catalogPeer(t, pool, name)
		require.Equal(t, protos.DBType_POSTGRES, peerType)
		require.NotEqual(t, firstOptions, options)
	})

	t.Run("without allowUpdate the existing peer is left as it is", func(t *testing.T) {
		peerType, before := catalogPeer(t, pool, name)
		require.Equal(t, protos.DBType_POSTGRES, peerType)

		res, err := CreatePeerNoValidate(t.Context(), pool, testSnowflakePeer(name), false)
		require.NoError(t, err)
		require.Equal(t, protos.CreatePeerStatus_CREATED, res.Status, res.Message)

		peerType, after := catalogPeer(t, pool, name)
		require.Equal(t, protos.DBType_POSTGRES, peerType)
		require.Equal(t, before, after)
	})
}
