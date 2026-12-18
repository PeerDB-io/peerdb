package connpostgres

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/jackc/pglogrepl"

	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// processDDLMessage turns a captured DDL message into a DDLRecord at the message's position in
// the stream. A message this PeerDB cannot read stops the pull, rather than losing its DDL.
func processDDLMessage[Items model.Items](
	ctx context.Context,
	p *PostgresCDCSource,
	msg *pglogrepl.LogicalDecodingMessage,
) (model.Record[Items], error) {
	logger := internal.LoggerFromCtx(ctx)
	decoded, err := ddl.Decode(ctx, p.conn, msg.Content, p.mirroredRelIDs)
	if err != nil {
		return nil, exceptions.NewDDLReplicationError("", fmt.Sprintf("cannot read the DDL message at LSN %s", msg.LSN), err, true)
	}
	childToParent, relkinds := decoded.FollowHierarchy(p.childToParentRelIDMapping, p.srcTableIDNameMapping,
		p.handleInheritanceForNonPartitionedTables)
	p.childToParentRelIDMapping = childToParent
	maps.Copy(p.idToRelKindMap, relkinds)
	mirrored := make(map[uint32]string)
	for _, relID := range decoded.RelIDs {
		if name, ok := p.srcTableIDNameMapping[relID]; ok {
			mirrored[relID] = name
		}
	}
	logger.Info("replicating DDL from source",
		slog.String("commandTag", decoded.CommandTag),
		slog.String("lsn", msg.LSN.String()),
		slog.Any("mirroredTables", slices.Sorted(maps.Values(mirrored))),
		slog.Int("payloadBytes", len(decoded.Payload)))
	return &model.DDLRecord[Items]{
		BaseRecord:     p.baseRecord(msg.LSN),
		Payload:        string(decoded.Payload),
		MirroredTables: mirrored,
	}, nil
}
