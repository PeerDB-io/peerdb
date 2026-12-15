package structured

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

func TestSupportedSourcePeer(t *testing.T) {
	require.True(t, SupportedSourcePeer(&protos.Peer{
		Config: &protos.Peer_MongoConfig{MongoConfig: &protos.MongoConfig{}},
	}))
	require.False(t, SupportedSourcePeer(&protos.Peer{
		Config: &protos.Peer_ClickhouseConfig{ClickhouseConfig: &protos.ClickhouseConfig{}},
	}))
	require.False(t, SupportedSourcePeer(&protos.Peer{}))
}

func TestValidateColumns(t *testing.T) {
	require.NoError(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "team", DestinationType: "String"},
		{SourceName: "pts", DestinationType: "Nullable(Int64)"},
	}, nil))
	// a column typed by the source connector, such as a document key, needs no type
	require.NoError(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "_id", Ordering: 1},
		{SourceName: "team", DestinationType: "String", Ordering: 2},
	}, []string{"_id"}))

	require.ErrorContains(t, ValidateColumns("db.coll", nil, nil),
		"no columns are specified for table db.coll")
	require.ErrorContains(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "_id", Ordering: 1},
	}, []string{"_id"}), "no columns are specified for table db.coll")
	require.ErrorContains(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "_id", DestinationType: "Int64 NOT NULL"},
		{SourceName: "team", DestinationType: "String"},
	}, []string{"_id"}), "invalid column type")
	require.ErrorContains(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "pts", DestinationType: "Int64 NOT NULL"},
	}, nil), "invalid column type")
	require.ErrorContains(t, ValidateColumns("db.coll", []*protos.ColumnSetting{
		{SourceName: "team", DestinationType: "Nullable(String)"},
		{SourceName: "pts"},
	}, nil), "no destination type specified for table db.coll: [pts]")
}
