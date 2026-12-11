package ddl

import (
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
)

// The capture tests connect to the source Postgres and the catalog, so load connection settings
// from the project-root .env like the other test suites do.
func init() {
	testutil.LoadEnv()
}
