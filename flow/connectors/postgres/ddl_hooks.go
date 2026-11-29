package connpostgres

import (
	"context"
	"errors"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
)

// The source side of DDL replication goes through ddlhooks; see that package.

var errDDLReplicationUnavailable = errors.New("DDL replication is not available in this PeerDB build")

// CheckDDLCapturePrerequisites verifies that DDL capture can be installed for a mirror, and that
// the mirror can use it, without changing anything.
func (c *PostgresConnector) CheckDDLCapturePrerequisites(
	ctx context.Context, flowJobName string, publication string, sourceTables []string,
) error {
	s := ddlhooks.Get()
	if s == nil {
		return errDDLReplicationUnavailable
	}
	return s.CheckPrerequisites(ctx, c.conn, flowJobName, publication, sourceTables)
}

// InstallDDLCapture sets up DDL capture for a mirror; it runs before the slot is created.
func (c *PostgresConnector) InstallDDLCapture(
	ctx context.Context, flowJobName string, publication string, sourceTables []string,
) error {
	s := ddlhooks.Get()
	if s == nil {
		return errDDLReplicationUnavailable
	}
	return s.Install(ctx, c.conn, flowJobName, publication, sourceTables)
}

// TrackDDLTables records the state of tables added to a mirror that replicates DDL.
func (c *PostgresConnector) TrackDDLTables(ctx context.Context, flowJobName string, sourceTables []string) error {
	if s := ddlhooks.Get(); s != nil {
		return s.TrackTables(ctx, c.conn, flowJobName, sourceTables)
	}
	return nil
}

// EnsureDDLCaptureRegistration registers a mirror with DDL capture again when a pull starts.
func (c *PostgresConnector) EnsureDDLCaptureRegistration(ctx context.Context, flowJobName string) error {
	s := ddlhooks.Get()
	if s == nil {
		return errDDLReplicationUnavailable
	}
	return s.EnsureRegistered(ctx, c.conn, flowJobName)
}

// UninstallDDLCapture unregisters a mirror from DDL capture; it does nothing for other mirrors.
func (c *PostgresConnector) UninstallDDLCapture(ctx context.Context, flowJobName string) error {
	if s := ddlhooks.Get(); s != nil {
		return s.Uninstall(ctx, c.conn, flowJobName)
	}
	return nil
}

// DDLCaptureInstallation reports the DDL capture installed on the source database.
func (c *PostgresConnector) DDLCaptureInstallation(ctx context.Context) (ddlhooks.Installation, error) {
	s := ddlhooks.Get()
	if s == nil {
		return ddlhooks.Installation{}, errDDLReplicationUnavailable
	}
	return s.Installation(ctx, c.conn)
}
