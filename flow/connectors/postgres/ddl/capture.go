// Package ddl captures DDL on a Postgres source and reproduces it on a Postgres destination.
//
// The source side is capture.sql: event triggers that emit one transactional logical message per
// DDL command, carrying the state of every affected relation and type before and after it. The
// destination side turns those states into statements, so no SQL text is ever parsed or
// replayed.
package ddl

import (
	_ "embed"
	"fmt"
	"strconv"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

//go:embed capture.sql
var captureSQL string

const (
	// Version of capture.sql and of the message payload. Bump it whenever either changes.
	// Installations PeerDB manages are upgraded in place; user-managed ones keep working as
	// long as their version is at least MinVersion, and the operator is asked to upgrade them.
	Version = 1
	// MinVersion is the oldest installed capture (and payload) version this PeerDB accepts.
	// Keep it at Version-1 at most one release behind: PeerDB must still apply its payloads.
	MinVersion = 1
	// MessagePrefix is the logical decoding message prefix of captured DDL.
	MessagePrefix = "peerdb_ddl"
	// SkipCaptureSetting, set to 'on', stops the event triggers from capturing. PeerDB sets it
	// when it applies DDL on a database that might also be a captured source.
	SkipCaptureSetting = "peerdb.skip_ddl_capture"
	// Schema holds everything capture.sql installs.
	Schema = "_peerdb_ddl"
	// ManagedByUser marks an installation a superuser ran by hand; PeerDB never changes it.
	ManagedByUser = "user"
)

// InstallSQL returns the script that installs or upgrades the capture objects. It is idempotent
// and must run in a single transaction, using the simple query protocol.
func InstallSQL() string {
	return strings.ReplaceAll(captureSQL, "{{VERSION}}", strconv.Itoa(Version))
}

// UserInstallSQL is the script a superuser runs on the source database so that PeerDB can
// replicate DDL as role, which need not be a superuser: InstallSQL, marked as user-managed, plus
// the grants PeerDB uses to register mirrors, record their tables and authenticate messages.
// It is idempotent; running a newer one upgrades the installation.
func UserInstallSQL(role string) string {
	r := common.QuoteIdentifier(role)
	return fmt.Sprintf(`-- PeerDB DDL capture, version %[1]d.
-- Run as a superuser (or your provider's administrator role, such as rds_superuser), connected
-- to the source database, in one transaction:  psql -1 -v ON_ERROR_STOP=1 -f <this file>
-- It lets PeerDB replicate DDL as %[2]s without being a superuser. PeerDB detects it, and never
-- changes or removes it; run the script of a newer PeerDB version to upgrade it.

%[3]s
-- this installation is managed by you, not by PeerDB
INSERT INTO _peerdb_ddl.settings VALUES ('managed_by', '%[4]s')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;

-- what PeerDB's user needs: register its mirrors, record their tables' state, and read the key
-- that authenticates captured DDL messages
GRANT USAGE ON SCHEMA _peerdb_ddl TO %[2]s;
GRANT SELECT ON _peerdb_ddl.settings, _peerdb_ddl.secret TO %[2]s;
GRANT SELECT, INSERT, UPDATE, DELETE ON _peerdb_ddl.mirrors TO %[2]s;
GRANT EXECUTE ON FUNCTION _peerdb_ddl.version(), _peerdb_ddl.track(oid[]) TO %[2]s;
`, Version, r, strings.TrimSpace(InstallSQL()), ManagedByUser)
}

// UninstallSQL removes everything InstallSQL created.
const UninstallSQL = `DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_end;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_sql_drop;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_table_rewrite;
DROP SCHEMA IF EXISTS _peerdb_ddl CASCADE;`
