// Package ddlhooks connects Postgres CDC to DDL replication.
//
// The implementation lives in flow/connectors/postgres/ddl and registers itself here when it is
// linked in. Postgres source code calls it only through this interface, so the two can change
// independently. When nothing is registered, mirrors cannot set replicate_ddl.
package ddlhooks

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
)

// ErrNotAuthentic is returned by Source.Decode for a message that was not written by DDL
// capture (any role can call pg_logical_emit_message).
var ErrNotAuthentic = errors.New("DDL message failed authentication")

// Installation describes the DDL capture installed on a source database.
type Installation struct {
	// Version is 0 when DDL capture is not installed.
	Version int32
	// UserManaged installations were installed by a superuser with the script from
	// UserInstallScript; PeerDB never changes or removes them.
	UserManaged bool
}

// Decoded is an authenticated captured DDL message.
type Decoded struct {
	// CommandTag of the captured statement, e.g. ALTER TABLE
	CommandTag string
	// Payload to store and apply on the destination
	Payload []byte
	// RelIDs are the source relids the message describes
	RelIDs []uint32
}

// Source is the source side of DDL replication.
type Source interface {
	// MessagePrefix is the prefix of the logical decoding messages that carry captured DDL.
	MessagePrefix() string
	// CheckPrerequisites verifies that Install would succeed and that the mirror could read
	// captured DDL, without changing anything.
	CheckPrerequisites(ctx context.Context, conn *pgx.Conn, flowJobName string, publication string,
		sourceTables []string) error
	// Install sets up DDL capture for a mirror. It runs before the replication slot is created.
	Install(ctx context.Context, conn *pgx.Conn, flowJobName string, publication string, sourceTables []string) error
	// TrackTables records the state of tables added to a mirror that replicates DDL. It does
	// nothing for other mirrors.
	TrackTables(ctx context.Context, conn *pgx.Conn, flowJobName string, sourceTables []string) error
	// Uninstall unregisters a mirror, removing DDL capture once no mirror uses it. It does nothing
	// for mirrors that never installed it.
	Uninstall(ctx context.Context, conn *pgx.Conn, flowJobName string) error
	// MessageKey reads the key that authenticates captured DDL messages.
	MessageKey(ctx context.Context, conn *pgx.Conn) (string, error)
	// Decode authenticates a captured DDL message. It returns ErrNotAuthentic for messages DDL
	// capture did not write.
	Decode(key string, content []byte) (Decoded, error)
	// Installation reports what is installed on the source database.
	Installation(ctx context.Context, conn *pgx.Conn) (Installation, error)
	// OutdatedNotice returns the notice for the operator when an installation is older than this
	// PeerDB's but still usable, nil otherwise.
	OutdatedNotice(Installation) error
	// UserInstallScript is the SQL a superuser runs so that PeerDB can replicate DDL as role,
	// which need not be a superuser, and the capture version it installs.
	UserInstallScript(role string) (string, int32)
}

var source atomic.Pointer[Source]

// Register makes DDL replication available; the implementation calls it from init.
func Register(s Source) {
	source.Store(&s)
}

// Get returns the registered implementation, or nil when DDL replication is not available.
func Get() Source {
	if s := source.Load(); s != nil {
		return *s
	}
	return nil
}
