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
	p.followHierarchy(decoded.Tables)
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

// followHierarchy keeps the child-to-parent remapping in step with the partitions and inheritance
// children a DDL message attached, detached, created or dropped: rows of a detached child must
// stop going to the parent, whose destination no longer has it.
func (p *PostgresCDCSource) followHierarchy(tables []ddl.TableChange) {
	remaps := func(parentRelkind string) bool {
		return parentRelkind == "p" || (parentRelkind == "r" && p.handleInheritanceForNonPartitionedTables)
	}
	for i := range tables {
		t := &tables[i]
		relID := uint32(t.OID)
		if t.Post == nil {
			delete(p.childToParentRelIDMapping, relID)
			continue
		}
		if _, mirrored := p.srcTableIDNameMapping[relID]; mirrored {
			if !remaps(t.Post.Relkind) {
				continue
			}
			children := make(map[uint32]struct{}, len(t.Post.Children))
			for _, child := range t.Post.Children {
				children[uint32(child.OID)] = struct{}{}
			}
			for child, parent := range p.childToParentRelIDMapping {
				if _, ok := children[child]; parent == relID && !ok {
					delete(p.childToParentRelIDMapping, child)
				}
			}
			for child := range children {
				_, mapped := p.childToParentRelIDMapping[child]
				if _, childMirrored := p.srcTableIDNameMapping[child]; !mapped && !childMirrored {
					p.childToParentRelIDMapping[child] = relID
				}
			}
			p.idToRelKindMap[relID] = t.Post.Relkind[0]
			continue
		}
		// as a child: remapped to its first mirrored parent, as getChildToParentRelIDMap does
		delete(p.childToParentRelIDMapping, relID)
		parentRelkind := "r"
		if t.Post.PartitionBound != nil {
			parentRelkind = "p"
		}
		if !remaps(parentRelkind) {
			continue
		}
		for _, parent := range t.Post.Parents {
			if _, ok := p.srcTableIDNameMapping[uint32(parent.OID)]; ok {
				p.childToParentRelIDMapping[relID] = uint32(parent.OID)
				p.idToRelKindMap[uint32(parent.OID)] = parentRelkind[0]
				break
			}
		}
	}
}
