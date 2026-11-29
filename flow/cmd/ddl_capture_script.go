package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddl"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// GetPostgresDDLCaptureScript returns the psql script to run on a Postgres source before creating
// mirrors that replicate DDL from it and, for a peer, the command that runs it for the peer's user
// and, when it can reach the peer, what is installed there now.
func (h *FlowRequestHandler) GetPostgresDDLCaptureScript(
	ctx context.Context,
	req *protos.PostgresDDLCaptureScriptRequest,
) (*protos.PostgresDDLCaptureScriptResponse, APIError) {
	res := &protos.PostgresDDLCaptureScriptResponse{Script: ddl.Script, Version: ddl.Version}
	if req.PeerName == "" {
		return res, nil
	}

	peer, err := connectors.LoadPeer(ctx, h.pool, req.PeerName)
	if err != nil {
		return nil, NewNotFoundApiError(fmt.Errorf("failed to load peer %s: %w", req.PeerName, err))
	}
	pgConfig := peer.GetPostgresConfig()
	if pgConfig == nil {
		return nil, NewInvalidArgumentApiError(fmt.Errorf("peer %s is not a Postgres peer", req.PeerName))
	}
	res.Command = installCommandLine(pgConfig.User)

	conn, connClose, err := connectors.GetAs[*connpostgres.PostgresConnector](ctx, nil, peer)
	if err != nil {
		slog.WarnContext(ctx, "cannot reach peer to check DDL capture", slog.String("peer", req.PeerName), slog.Any("error", err))
		return res, nil
	}
	defer connClose(ctx)
	installed, err := ddl.InstalledVersion(ctx, conn.Conn())
	if err != nil {
		slog.WarnContext(ctx, "cannot check DDL capture", slog.String("peer", req.PeerName), slog.Any("error", err))
		return res, nil
	}
	res.InstalledVersion = &installed
	return res, nil
}

var shellSafe = regexp.MustCompile(`^[A-Za-z0-9_./=:@%+-]+$`)

// installCommandLine is ddl.InstallCommand quoted for a POSIX shell, so that a user name with
// spaces or quotes survives being pasted into a terminal.
func installCommandLine(role string) string {
	command := ddl.InstallCommand(role)
	for i, arg := range command {
		if !shellSafe.MatchString(arg) {
			command[i] = "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}
	}
	return strings.Join(command, " ")
}
