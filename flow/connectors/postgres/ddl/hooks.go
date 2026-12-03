package ddl

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
)

func init() {
	ddlhooks.Register(source{})
}

// source implements ddlhooks.Source.
type source struct{}

func (source) MessagePrefix() string { return MessagePrefix }

func (source) CheckPrerequisites(
	ctx context.Context, conn *pgx.Conn, flowJobName string, publication string, sourceTables []string,
) error {
	return CheckPrerequisites(ctx, conn, flowJobName, publication, sourceTables)
}

func (source) Install(
	ctx context.Context, conn *pgx.Conn, flowJobName string, publication string, sourceTables []string,
) error {
	return Install(ctx, conn, flowJobName, publication, sourceTables)
}

func (source) TrackTables(ctx context.Context, conn *pgx.Conn, flowJobName string, sourceTables []string) error {
	return TrackTables(ctx, conn, flowJobName, sourceTables)
}

func (source) Uninstall(ctx context.Context, conn *pgx.Conn, flowJobName string) error {
	return Uninstall(ctx, conn, flowJobName)
}

func (source) EnsureRegistered(ctx context.Context, conn *pgx.Conn, flowJobName string) error {
	return EnsureRegistered(ctx, conn, flowJobName)
}

// Decode checks that this PeerDB can apply a message's payload. GRANT and REVOKE do not say
// what they changed, so their messages are completed with the mirrored relations' ACLs, read from
// the source now.
func (source) Decode(
	ctx context.Context, conn *pgx.Conn, payload []byte, mirroredRelIDs []uint32,
) (ddlhooks.Decoded, error) {
	msg, err := DecodePayload(payload)
	if err != nil {
		return ddlhooks.Decoded{}, err
	}
	if msg.Scope == ScopeACL {
		if payload, err = withACLs(ctx, conn, payload, mirroredRelIDs); err != nil {
			return ddlhooks.Decoded{}, err
		}
	}
	relIDs := make([]uint32, 0, len(msg.Tables))
	for _, table := range msg.Tables {
		relIDs = append(relIDs, uint32(table.OID))
	}
	if msg.Scope == ScopeACL {
		relIDs = append(relIDs, mirroredRelIDs...)
	}
	return ddlhooks.Decoded{CommandTag: msg.Tag, Payload: payload, RelIDs: relIDs}, nil
}

func (source) Installation(ctx context.Context, conn *pgx.Conn) (ddlhooks.Installation, error) {
	return Installation(ctx, conn)
}

func (source) OutdatedNotice(installed ddlhooks.Installation) error {
	return OutdatedNotice(installed)
}

func (source) UserInstallScript(role string) (string, int32) {
	return UserInstallSQL(role), Version
}
