//go:build tilt

package mysql

import (
	"fmt"
	"log/slog"
	"testing"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
)

func init() {
	testutil.LoadEnv()
}

func connectMySQL(t *testing.T) *client.Conn {
	t.Helper()
	addr := fmt.Sprintf("%s:%d", testutil.MySQLTestHost(), testutil.MySQLTestPort())
	conn, err := client.Connect(addr, "root", testutil.MySQLTestRootPasswordWithFallback("cipass"), "")
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Logf("mysql connection close failed: %v", err)
		}
	})
	return conn
}

func TestHasReplicaWithServerIdAccessDenied(t *testing.T) {
	t.Parallel()
	rootConn := connectMySQL(t)

	user := "noreplicas_" + common.RandomString(8)
	_, err := rootConn.Execute(fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY 'cipass'", user))
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := rootConn.Execute(fmt.Sprintf("DROP USER '%s'@'%%'", user)); err != nil {
			t.Logf("failed to drop user %s: %v", user, err)
		}
	})
	// Denied on every flavor: MySQL needs REPLICATION SLAVE, MariaDB needs REPLICATION MASTER ADMIN.
	_, err = rootConn.Execute(fmt.Sprintf("GRANT REPLICATION CLIENT ON *.* TO '%s'@'%%'", user))
	require.NoError(t, err)

	addr := fmt.Sprintf("%s:%d", testutil.MySQLTestHost(), testutil.MySQLTestPort())
	conn, err := client.Connect(addr, user, "cipass", "")
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Logf("restricted connection close failed: %v", err)
		}
	})

	found, err := HasReplicaWithServerId(conn, 1987, log.NewStructuredLogger(slog.Default()))
	require.NoError(t, err)
	require.False(t, found)
}
