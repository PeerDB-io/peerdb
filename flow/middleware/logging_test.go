package middleware

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

func TestLogFieldAttrs(t *testing.T) {
	mapping := BuildLogFieldMapping(t.Context())
	method := func(name string) string { return "/" + GrpcFullServiceName + "/" + name }

	tests := []struct {
		method string
		req    proto.Message
		want   []any
	}{
		{
			method: "CreateCDCFlow",
			//nolint:gocritic // API request type
			req:  &protos.CreateCDCFlowRequest{ConnectionConfigs: &protos.FlowConnectionConfigs{FlowJobName: "cdc"}},
			want: []any{slog.String("flowName", "cdc")},
		},
		{
			method: "ValidateCDCMirror",
			req:    &protos.CreateCDCFlowRequest{},
		},
		{
			method: "CreateQRepFlow",
			req:    &protos.CreateQRepFlowRequest{QrepConfig: &protos.QRepConfig{FlowJobName: "qrep"}},
			want:   []any{slog.String("flowName", "qrep")},
		},
		{
			method: "InitialLoadSummary",
			req:    &protos.InitialLoadSummaryRequest{ParentMirrorName: "parent"},
			want:   []any{slog.String("flowName", "parent")},
		},
		{
			method: "GetFlowTags",
			req:    &protos.GetFlowTagsRequest{FlowName: "tags"},
			want:   []any{slog.String("flowName", "tags")},
		},
		{
			method: "MirrorStatus",
			req:    &protos.MirrorStatusRequest{FlowJobName: "status"},
			want:   []any{slog.String("flowName", "status")},
		},
		{
			method: "DropPeer",
			req:    &protos.DropPeerRequest{PeerName: "pg"},
			want:   []any{slog.String("peerName", "pg")},
		},
		{
			method: "CreatePeer",
			req:    &protos.CreatePeerRequest{Peer: &protos.Peer{Name: "ch"}},
			want:   []any{slog.String("peerName", "ch")},
		},
		{
			method: "GetVersion",
			req:    &protos.PeerDBVersionRequest{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.method, func(t *testing.T) {
			got := appendLogFieldAttrs(nil, tc.req.ProtoReflect(), mapping[method(tc.method)])
			require.Equal(t, tc.want, got)
		})
	}
}
