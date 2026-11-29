package connpostgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"github.com/jackc/pglogrepl"

	"github.com/PeerDB-io/peerdb/flow/alerting"
	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// isDDLMessage reports whether a logical decoding message carries captured DDL for this pull.
func (p *PostgresCDCSource) isDDLMessage(msg *pglogrepl.LogicalDecodingMessage) bool {
	if p.ddlKey == "" || !msg.Transactional {
		return false
	}
	s := ddlhooks.Get()
	return s != nil && msg.Prefix == s.MessagePrefix()
}

// processDDLMessage turns a captured DDL message into a DDLRecord at the message's position in
// the stream. Messages that fail authentication were not written by DDL capture (any role can
// call pg_logical_emit_message): they are reported and skipped. A payload this PeerDB cannot
// apply stops the pull, rather than reaching the destination.
func processDDLMessage[Items model.Items](
	ctx context.Context,
	p *PostgresCDCSource,
	msg *pglogrepl.LogicalDecodingMessage,
) (model.Record[Items], error) {
	logger := internal.LoggerFromCtx(ctx)
	decoded, err := ddlhooks.Get().Decode(p.ddlKey, msg.Content)
	if errors.Is(err, ddlhooks.ErrNotAuthentic) {
		logger.Error("ignoring DDL message that failed authentication", slog.String("lsn", msg.LSN.String()))
		if p.alerter != nil {
			p.alerter.LogFlowWarning(ctx, p.flowJobName, fmt.Errorf(
				"ignored a %s logical message at LSN %s that was not written by PeerDB's DDL capture", msg.Prefix, msg.LSN))
		}
		return nil, nil
	}
	if err != nil {
		logger.Error("cannot read DDL message", slog.String("lsn", msg.LSN.String()), slog.Any("error", err))
		return nil, exceptions.NewDDLReplicationError("", fmt.Sprintf("cannot read the DDL message at LSN %s: %v", msg.LSN, err), true)
	}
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

// outdatedDDLCaptureNoticed remembers, per mirror and installed version, that the operator was
// already asked to upgrade a DDL capture installation.
var outdatedDDLCaptureNoticed sync.Map

// noticeOutdatedDDLCapture asks the operator, once per process, to upgrade a DDL capture
// installation that is older than this PeerDB's but still usable, so replication goes on.
func (c *PostgresConnector) noticeOutdatedDDLCapture(ctx context.Context, alerter *alerting.Alerter, flowJobName string) {
	installed, err := c.DDLCaptureInstallation(ctx)
	if err != nil {
		return
	}
	outdated := ddlhooks.Get().OutdatedNotice(installed)
	if outdated == nil {
		return
	}
	if _, seen := outdatedDDLCaptureNoticed.LoadOrStore(fmt.Sprintf("%s/%d", flowJobName, installed.Version), struct{}{}); seen {
		return
	}
	if alerter != nil {
		_ = alerter.LogFlowError(ctx, flowJobName, exceptions.NewDDLReplicationError("", outdated.Error(), false))
	}
}

// fetchDDLKey reads the key that authenticates captured DDL messages.
func (c *PostgresConnector) fetchDDLKey(ctx context.Context) (string, error) {
	s := ddlhooks.Get()
	if s == nil {
		return "", errDDLReplicationUnavailable
	}
	return s.MessageKey(ctx, c.conn)
}
