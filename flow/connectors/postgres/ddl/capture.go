// Package ddl captures DDL on a Postgres source and reproduces it on a Postgres destination.
//
// The source side is capture.sql: event triggers that emit one transactional logical message per
// DDL command, carrying the state of every affected relation and type after it. The destination
// side turns those states into statements, so no SQL text is ever parsed or replayed.
package ddl

import _ "embed"

// Script is capture.sql, which an operator runs on a source database with InstallCommand. It is
// the same for every source: the role PeerDB connects as is a psql variable.
//
//go:embed capture.sql
var Script string

const (
	// Version of Script and of the message payload, which Script also returns from
	// _peerdb_ddl.capture_version(). Bump both whenever either changes: validation and setup then
	// fail until an operator runs the new Script on the source, and pull stops at the first message
	// of another version.
	Version = 1
	// MessagePrefix is the logical decoding message prefix of captured DDL.
	MessagePrefix = "peerdb_ddl"
	// ScriptFile is the file name InstallCommand reads Script from.
	ScriptFile = "peerdb_ddl_capture.sql"
)

// InstallCommand is the psql command line that installs Script, saved as ScriptFile, on the
// database psql connects to, for mirrors that connect as role. It runs as a role that can create
// event triggers (a superuser, or the provider's administrator role such as rds_superuser); role
// needs no such privilege, and gets only what PeerDB uses. Running it again upgrades or repairs
// the installation.
func InstallCommand(role string) []string {
	return []string{"psql", "-X", "-1", "-v", "ON_ERROR_STOP=1", "-v", "role=" + role, "-f", ScriptFile}
}
