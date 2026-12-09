package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	connpostgres "github.com/PeerDB-io/peerdb/flow/connectors/postgres"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// TestGetSlotInfoForFlow verifies that GetSlotInfo returns only a mirror's own replication slot when
// flow_job_name is set, and that the listing without flow_job_name is unchanged.
//
// The source database holds four slots during the test:
//   - defaultSlot: slot of a mirror that uses the default slot name
//   - customSlot: slot of a mirror that was configured with its own slot and publication
//   - otherMirrorSlot: named like a PeerDB slot, stands in for a mirror that reads from the same database through another peer
//   - unmanagedSlot: a slot that PeerDB has nothing to do with
//
// A third mirror exists only in the catalog and has no slot.
func (s APITestSuite) TestGetSlotInfoForFlow() {
	if _, ok := s.source.(*PostgresSource); !ok {
		s.t.Skip("only for PostgreSQL")
	}
	type request = protos.PostgresPeerActivityInfoRequest

	otherMirrorSlot := connpostgres.GetDefaultSlotName("slotinfo_other_" + s.suffix)
	unmanagedSlot := "slotinfo_unmanaged_" + s.suffix
	customSlot := "slotinfo_customslot_" + s.suffix
	s.createReplicationSlot(otherMirrorSlot)
	s.createReplicationSlot(unmanagedSlot)

	tc := NewTemporalClient(s.t)
	defaultMirror := s.startMirrorForSlotInfo(tc, "slotinfo_default", "")
	customMirror := s.startMirrorForSlotInfo(tc, "slotinfo_custom", customSlot)
	defaultSlot := connpostgres.GetDefaultSlotName(defaultMirror.FlowJobName)
	peer := defaultMirror.SourceName
	mirrorWithoutSlot := s.insertMirrorWithoutSlot("slotinfo_noslot", peer)

	listSlots := func(t *testing.T, req *request) []string {
		t.Helper()
		res, err := s.GetSlotInfo(t.Context(), req)
		require.NoError(t, err)
		names := make([]string, len(res.SlotData))
		for i, slot := range res.SlotData {
			names[i] = slot.SlotName
		}
		return names
	}

	s.t.Run("without flow_job_name the listing covers the whole database", func(t *testing.T) {
		// other tests create slots in the same database, so only the slots of this test are checked
		all := listSlots(t, &request{PeerName: peer})
		require.Subset(t, all, []string{defaultSlot, customSlot, otherMirrorSlot, unmanagedSlot})

		managedOnly := listSlots(t, &request{PeerName: peer, PeerdbManagedOnly: true})
		require.Subset(t, managedOnly, []string{defaultSlot, customSlot, otherMirrorSlot})
		require.NotContains(t, managedOnly, unmanagedSlot)
	})

	s.t.Run("with flow_job_name only the slot of that mirror is returned", func(t *testing.T) {
		require.Equal(t, []string{defaultSlot}, listSlots(t, &request{PeerName: peer, FlowJobName: defaultMirror.FlowJobName}))
		require.Equal(t, []string{customSlot}, listSlots(t, &request{PeerName: peer, FlowJobName: customMirror.FlowJobName}))
		// peerdb_managed_only does not apply to a mirror's own slot
		require.Equal(t, []string{customSlot},
			listSlots(t, &request{PeerName: peer, FlowJobName: customMirror.FlowJobName, PeerdbManagedOnly: true}))
		// a mirror without a slot gets an empty list, not the listing of the whole database
		require.Empty(t, listSlots(t, &request{PeerName: peer, FlowJobName: mirrorWithoutSlot}))
	})

	s.t.Run("a flow that cannot be resolved for the peer is an error", func(t *testing.T) {
		_, err := s.GetSlotInfo(t.Context(), &request{PeerName: peer, FlowJobName: "slotinfo_missing_" + s.suffix})
		require.Equal(t, codes.NotFound, status.Code(err), err)

		// the mirror exists, but it does not read from this peer
		_, err = s.GetSlotInfo(t.Context(), &request{PeerName: s.ch.Peer().Name, FlowJobName: defaultMirror.FlowJobName})
		require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	})
}

// createReplicationSlot creates a logical slot in the source database and drops it when the test ends.
func (s APITestSuite) createReplicationSlot(slotName string) {
	s.t.Helper()
	_, err := s.pg.Conn().Exec(s.t.Context(), "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", slotName)
	require.NoError(s.t, err)
	s.t.Cleanup(func() {
		_, _ = s.pg.Conn().Exec(context.Background(),
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", slotName)
	})
}

// insertMirrorWithoutSlot adds a CDC mirror to the catalog without starting it, so its slot never exists.
// It stands in for a mirror that has no slot, such as an initial-load-only mirror, and returns the mirror's name.
func (s APITestSuite) insertMirrorWithoutSlot(name string, sourcePeer string) string {
	s.t.Helper()
	flowJobName := name + "_" + s.suffix

	configBytes, err := proto.Marshal(&protos.FlowConnectionConfigsCore{
		FlowJobName:     flowJobName,
		SourceName:      sourcePeer,
		DestinationName: s.ch.Peer().Name,
	})
	require.NoError(s.t, err)
	_, err = s.catalog.Exec(s.t.Context(), `
		INSERT INTO flows (workflow_id, name, source_peer, destination_peer, config_proto, status, description)
		VALUES ($1, $2, (SELECT id FROM peers WHERE name = $3), (SELECT id FROM peers WHERE name = $4), $5, $6, 'gRPC')
	`, flowJobName+"-peerflow", flowJobName, sourcePeer, s.ch.Peer().Name, configBytes, protos.FlowStatus_STATUS_COMPLETED)
	require.NoError(s.t, err)
	s.t.Cleanup(func() {
		_, _ = s.catalog.Exec(context.Background(), "DELETE FROM flows WHERE name = $1", flowJobName)
	})
	return flowJobName
}

// startMirrorForSlotInfo starts a CDC mirror of a new table and returns once the mirror is running.
// With customSlot set, the mirror uses that slot and a publication of its own instead of the defaults.
func (s APITestSuite) startMirrorForSlotInfo(tc client.Client, name string, customSlot string) *protos.FlowConnectionConfigs {
	s.t.Helper()
	ctx := s.t.Context()

	require.NoError(s.t, s.source.Exec(ctx,
		fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, name))))
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:      name + "_" + s.suffix,
		TableNameMapping: map[string]string{AttachSchema(s, name): name},
		Destination:      s.ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	if customSlot != "" {
		publication := "slotinfo_pub_" + s.suffix
		// the publication must exist before the slot, pgoutput fails on changes decoded from before it
		require.NoError(s.t, s.source.Exec(ctx,
			fmt.Sprintf(`CREATE PUBLICATION "%s" FOR TABLE %s`, publication, AttachSchema(s, name))))
		s.t.Cleanup(func() {
			_ = s.source.Exec(context.Background(), fmt.Sprintf(`DROP PUBLICATION IF EXISTS "%s"`, publication))
		})
		s.createReplicationSlot(customSlot)
		flowConnConfig.ReplicationSlotName = customSlot
		flowConnConfig.PublicationName = publication
	}

	_, err := s.CreateCDCFlow(ctx, &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.NoError(s.t, err)
	// cleanups run in reverse order: the mirror is dropped before its slot and publication
	cleanupMirrorAndPeers(s, flowConnConfig.FlowJobName)
	env, err := GetPeerflow(ctx, s.catalog, tc, flowConnConfig.FlowJobName)
	require.NoError(s.t, err)
	SetupCDCFlowStatusQuery(s.t, env, flowConnConfig)
	if customSlot == "" {
		// the mirror creates a default slot itself while it starts up
		s.waitForActiveSlotForPostgresMirror(env, flowConnConfig.FlowJobName)
	}
	return flowConnConfig
}
