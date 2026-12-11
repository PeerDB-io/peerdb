package monitoring

import (
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
)

// The monitoring tests connect to the catalog, so load connection settings from
// the project-root .env like the other test suites do.
func init() {
	testutil.LoadEnv()
}
