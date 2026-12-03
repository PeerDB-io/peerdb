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

// ManagedByPeerDB marks an installation PeerDB made; it upgrades and removes it.
const ManagedByPeerDB = "peerdb"

// InstallSQL returns the script that installs or upgrades the capture objects, which only roles
// may switch off with SkipCaptureSetting. It is idempotent and must run in a single transaction,
// using the simple query protocol.
func InstallSQL(managedBy string, roles []string) string {
	quoted := make([]string, 0, len(roles))
	for _, role := range roles {
		quoted = append(quoted, quoteLiteral(role))
	}
	return strings.NewReplacer(
		"{{VERSION}}", strconv.Itoa(Version),
		"{{MANAGED_BY}}", managedBy,
		"{{ROLES}}", "ARRAY["+strings.Join(quoted, ",")+"]",
	).Replace(captureSQL)
}

// UserInstallSQL is the script a superuser runs on the source database so that PeerDB can
// replicate DDL as role, which need not be a superuser: the capture objects, marked as
// user-managed, plus the grants PeerDB uses to register mirrors and describe their tables. It
// is idempotent; running a newer one upgrades the installation.
func UserInstallSQL(role string) string {
	r := common.QuoteIdentifier(role)
	return fmt.Sprintf(`-- PeerDB DDL capture, version %[1]d.
-- Run as a superuser (or your provider's administrator role, such as rds_superuser), connected
-- to the source database, in one transaction:  psql -1 -v ON_ERROR_STOP=1 -f <this file>
-- It lets PeerDB replicate DDL as %[2]s without being a superuser. PeerDB detects it, and never
-- changes or removes it; run the script of a newer PeerDB version to upgrade it.

%[3]s

-- what PeerDB's user needs: register its mirrors, and describe their tables when it starts
-- replicating them
GRANT USAGE ON SCHEMA _peerdb_ddl TO %[2]s;
GRANT SELECT, INSERT, UPDATE, DELETE ON _peerdb_ddl.mirrors TO %[2]s;
GRANT EXECUTE ON FUNCTION _peerdb_ddl.capture_version(), _peerdb_ddl.managed_by(), _peerdb_ddl.baseline(oid[]) TO %[2]s;
`, Version, r, strings.TrimSpace(InstallSQL(ManagedByUser, []string{role})))
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// UninstallSQL removes everything InstallSQL created.
const UninstallSQL = `DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_command_end;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_sql_drop;
DROP EVENT TRIGGER IF EXISTS _peerdb_ddl_table_rewrite;
DROP SCHEMA IF EXISTS _peerdb_ddl CASCADE;`
