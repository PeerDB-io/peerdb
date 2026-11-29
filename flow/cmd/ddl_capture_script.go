package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/connectors/postgres/ddlhooks"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// GetPostgresDDLCaptureScript returns the SQL a superuser runs on a Postgres source so that
// mirrors replicating DDL work without the source peer's user being a superuser, and, when it can
// reach the peer, what is installed there now.
func (h *FlowRequestHandler) GetPostgresDDLCaptureScript(
	ctx context.Context,
	req *protos.PostgresDDLCaptureScriptRequest,
) (*protos.PostgresDDLCaptureScriptResponse, APIError) {
	hooks := ddlhooks.Get()
	if hooks == nil {
		return nil, NewUnimplementedApiError(errors.New("DDL replication is not available in this PeerDB build"))
	}
	role := req.Role
	if req.PeerName != "" {
		peer, err := connectors.LoadPeer(ctx, h.pool, req.PeerName)
		if err != nil {
			return nil, NewNotFoundApiError(fmt.Errorf("failed to load peer %s: %w", req.PeerName, err))
		}
		pgConfig := peer.GetPostgresConfig()
		if pgConfig == nil {
			return nil, NewInvalidArgumentApiError(fmt.Errorf("peer %s is not a Postgres peer", req.PeerName))
		}
		if role == "" {
			role = pgConfig.User
		}
	}
	if role == "" {
		return nil, NewInvalidArgumentApiError(errors.New("either peer_name or role is required"))
	}

	script, version := hooks.UserInstallScript(role)
	res := &protos.PostgresDDLCaptureScriptResponse{Script: script, Version: version}
	if req.PeerName != "" {
		conn, connClose, err := connectors.GetByNameAs[*connpostgres.PostgresConnector](ctx, nil, h.pool, req.PeerName)
		if err != nil {
			slog.WarnContext(ctx, "cannot reach peer to check DDL capture", slog.String("peer", req.PeerName), slog.Any("error", err))
			return res, nil
		}
		defer connClose(ctx)
		installed, err := conn.DDLCaptureInstallation(ctx)
		if err != nil {
			slog.WarnContext(ctx, "cannot check DDL capture", slog.String("peer", req.PeerName), slog.Any("error", err))
			return res, nil
		}
		res.InstalledVersion = &installed.Version
		res.InstalledByUser = &installed.UserManaged
	}
	return res, nil
}
