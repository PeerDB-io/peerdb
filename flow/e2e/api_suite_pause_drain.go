package e2e

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	connmongo "github.com/PeerDB-io/peerdb/flow/connectors/mongo"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

// PauseDrainSource adapts one source type to the pause-drain scenarios.
type PauseDrainSource struct {
	// Setup creates srcTable holding one row and returns the config of a mirror replicating it into dstTable.
	Setup func(srcTable string, dstTable string) *protos.FlowConnectionConfigs
	// Insert adds a row to srcTable.
	Insert func(srcTable string, id int)
	// Cols lists the columns compared between source and destination.
	Cols string
}

// pauseDrainMirror is a running mirror with two batches synced whose normalize is stalled.
type pauseDrainMirror struct {
	t           *testing.T
	api         protos.FlowServiceClient
	unstall     func()
	source      PauseDrainSource
	flowJobName string
	srcTable    string
	dstTable    string
	env         WorkflowRun
	ch          ClickHouseSuite
}

func startStalledMirror(ch ClickHouseSuite, source PauseDrainSource, name string) *pauseDrainMirror {
	t := ch.T()
	t.Helper()

	api, err := NewApiClient()
	require.NoError(t, err)

	srcTable := AddSuffix(ch, name)
	dstTable := srcTable + "_dst"
	flowConnConfig := source.Setup(srcTable, dstTable)
	env := ExecutePeerflow(t, NewTemporalClient(t), flowConnConfig)
	SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	EnvWaitForEqualTablesWithNames(env, ch, "initial snapshot", srcTable, dstTable, source.Cols)

	unstall, err := ch.CreateSlowInsertViaMV(dstTable, 600)
	EnvNoError(t, env, err)
	m := &pauseDrainMirror{
		t:           t,
		api:         api,
		unstall:     sync.OnceFunc(unstall),
		source:      source,
		flowJobName: flowConnConfig.FlowJobName,
		srcTable:    srcTable,
		dstTable:    dstTable,
		env:         env,
		ch:          ch,
	}

	// each row is inserted once the previous one is synced, so every row gets its own batch
	for batch := int64(1); batch <= 2; batch++ {
		source.Insert(srcTable, int(batch)+1)
		EnvWaitFor(t, env, 3*time.Minute, "batches synced but not normalized", func() bool {
			return m.pendingBatches() >= batch
		})
	}
	return m
}

func (m *pauseDrainMirror) stop() {
	m.unstall()
	m.env.Cancel(m.t.Context())
	RequireEnvCanceled(m.t, m.env)
}

func (m *pauseDrainMirror) requestState(state protos.FlowStatus, drain bool) error {
	_, err := m.api.FlowStateChange(m.t.Context(), &protos.FlowStateChangeRequest{
		FlowJobName:        m.flowJobName,
		RequestedFlowState: state,
		Drain:              drain,
	})
	return err
}

func (m *pauseDrainMirror) waitForStatus(expected protos.FlowStatus) {
	m.t.Helper()
	EnvWaitFor(m.t, m.env, 3*time.Minute, "status "+expected.String(), func() bool {
		return m.env.GetFlowStatus(m.t) == expected
	})
}

// pendingBatches counts batches synced but not normalized. Shared-stream sources track them for the
// whole mirror, query-based CDC sources per table.
func (m *pauseDrainMirror) pendingBatches() int64 {
	m.t.Helper()
	var pending int64
	EnvNoError(m.t, m.env, m.ch.Catalog().QueryRow(m.t.Context(), `SELECT
		COALESCE((SELECT sync_batch_id - COALESCE(normalize_batch_id, 0)
			FROM metadata_last_sync_state WHERE job_name = $1), 0) +
		COALESCE((SELECT SUM(synced_batch_id - normalized_batch_id)::bigint
			FROM query_cdc_replication_state WHERE flow_name = $1), 0)`,
		m.flowJobName).Scan(&pending))
	return pending
}

// syncedBatches is the last synced batch of the mirror, summed over tables for query-based CDC sources.
func (m *pauseDrainMirror) syncedBatches() int64 {
	m.t.Helper()
	var synced int64
	EnvNoError(m.t, m.env, m.ch.Catalog().QueryRow(m.t.Context(), `SELECT
		COALESCE((SELECT sync_batch_id FROM metadata_last_sync_state WHERE job_name = $1), 0) +
		COALESCE((SELECT SUM(synced_batch_id)::bigint FROM query_cdc_replication_state WHERE flow_name = $1), 0)`,
		m.flowJobName).Scan(&synced))
	return synced
}

// requireDrainBlocked checks that the mirror keeps draining while normalize is stalled.
func (m *pauseDrainMirror) requireDrainBlocked() {
	m.t.Helper()
	m.waitForStatus(protos.FlowStatus_STATUS_DRAINING)
	for range 5 {
		time.Sleep(time.Second)
		require.Equal(m.t, protos.FlowStatus_STATUS_DRAINING, m.env.GetFlowStatus(m.t))
		require.Positive(m.t, m.pendingBatches())
	}
}

// requireDrained lets normalize proceed and checks that the mirror pauses with nothing left to normalize.
func (m *pauseDrainMirror) requireDrained() {
	m.t.Helper()
	m.unstall()
	m.waitForStatus(protos.FlowStatus_STATUS_PAUSED)
	require.Zero(m.t, m.pendingBatches())
	RequireEqualTablesWithNames(m.ch, m.srcTable, m.dstTable, m.source.Cols)
}

// RunPauseDrainFromRunning drains a running mirror.
func RunPauseDrainFromRunning(ch ClickHouseSuite, source PauseDrainSource) {
	m := startStalledMirror(ch, source, "drain_running")
	defer m.stop()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, true))
	m.requireDrainBlocked()
	m.requireDrained()
}

// RunPauseDrainFromPaused pauses a mirror without draining, then drains it. A row inserted while
// draining is not synced until the mirror resumes.
func RunPauseDrainFromPaused(ch ClickHouseSuite, source PauseDrainSource) {
	m := startStalledMirror(ch, source, "drain_paused")
	defer m.stop()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, false))
	m.waitForStatus(protos.FlowStatus_STATUS_PAUSED)
	require.Positive(m.t, m.pendingBatches(), "a plain pause must not normalize the pending batch")
	synced := m.syncedBatches()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, true))
	m.waitForStatus(protos.FlowStatus_STATUS_DRAINING)
	m.source.Insert(m.srcTable, 4)
	m.requireDrainBlocked()

	m.unstall()
	m.waitForStatus(protos.FlowStatus_STATUS_PAUSED)
	require.Zero(m.t, m.pendingBatches())
	require.Equal(m.t, synced, m.syncedBatches(), "draining must not sync new batches")

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_RUNNING, false))
	EnvWaitForEqualTablesWithNames(m.env, m.ch, "row inserted while draining synced after resume", m.srcTable, m.dstTable, m.source.Cols)
}

// RunPauseDrainInterruptedByPause sends a plain pause to a draining mirror: the drain stops before
// finishing and the pending batch is normalized once the mirror resumes.
func RunPauseDrainInterruptedByPause(ch ClickHouseSuite, source PauseDrainSource) {
	m := startStalledMirror(ch, source, "drain_interrupted")
	defer m.stop()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, true))
	m.requireDrainBlocked()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, false))
	m.waitForStatus(protos.FlowStatus_STATUS_PAUSED)
	require.Positive(m.t, m.pendingBatches(), "the interrupted drain must leave the pending batch")

	m.unstall()
	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_RUNNING, false))
	EnvWaitForEqualTablesWithNames(m.env, m.ch, "pending batch normalized after resume", m.srcTable, m.dstTable, m.source.Cols)
}

// RunPauseDrainRepeated sends a second drain request to a draining mirror: it is rejected and the
// drain in progress still completes.
func RunPauseDrainRepeated(ch ClickHouseSuite, source PauseDrainSource) {
	m := startStalledMirror(ch, source, "drain_repeated")
	defer m.stop()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, true))
	m.requireDrainBlocked()

	err := m.requestState(protos.FlowStatus_STATUS_PAUSED, true)
	require.Equal(m.t, codes.InvalidArgument, status.Code(err), err)
	m.requireDrainBlocked()
	m.requireDrained()
}

// RunPauseDrainRetriesFailedNormalize drains a mirror whose normalize fails: the mirror keeps draining,
// reports the error and pauses once normalize succeeds.
func RunPauseDrainRetriesFailedNormalize(ch ClickHouseSuite, source PauseDrainSource) {
	m := startStalledMirror(ch, source, "drain_failing")
	defer m.stop()

	// swap the stalling view for a failing one while nothing normalizes
	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, false))
	m.waitForStatus(protos.FlowStatus_STATUS_PAUSED)
	badMV := m.ch.NewMVManager(m.dstTable, "drain")
	require.NoError(m.t, badMV.CreateBadMV(m.t.Context()))
	m.unstall()

	require.NoError(m.t, m.requestState(protos.FlowStatus_STATUS_PAUSED, true))
	EnvWaitFor(m.t, m.env, 3*time.Minute, "drain error reported", func() bool {
		count, err := GetLogCount(m.t.Context(), m.ch.Catalog(), m.flowJobName, "error", "Intentional MV failure")
		return err == nil && count > 0
	})
	m.requireDrainBlocked()

	require.NoError(m.t, badMV.DropBadMV(m.t.Context()))
	m.requireDrained()
}

func (s APITestSuite) pauseDrainSource() PauseDrainSource {
	flowConnConfig := func(srcTable string, dstTable string) *protos.FlowConnectionConfigs {
		connectionGen := FlowConnectionGenerationConfig{
			FlowJobName:      srcTable,
			TableNameMapping: map[string]string{AttachSchema(s, srcTable): dstTable},
			Destination:      s.ch.Peer().Name,
		}
		config := connectionGen.GenerateFlowConnectionConfigs(s)
		config.DoInitialSnapshot = true
		return config
	}

	switch source := s.source.(type) {
	case *PostgresSource, *MySqlSource:
		insert := func(srcTable string, id int) {
			require.NoError(s.t, source.Exec(s.t.Context(),
				fmt.Sprintf("INSERT INTO %s(id, val) VALUES (%d, 'val')", AttachSchema(s, srcTable), id)))
		}
		return PauseDrainSource{
			Setup: func(srcTable string, dstTable string) *protos.FlowConnectionConfigs {
				require.NoError(s.t, source.Exec(s.t.Context(),
					fmt.Sprintf("CREATE TABLE %s(id int primary key, val text)", AttachSchema(s, srcTable))))
				insert(srcTable, 1)
				return flowConnConfig(srcTable, dstTable)
			},
			Insert: insert,
			Cols:   "id,val",
		}
	case *MongoSource:
		insert := func(srcTable string, id int) {
			_, err := source.AdminClient().Database(Schema(s)).Collection(srcTable).
				InsertOne(s.t.Context(), bson.D{bson.E{Key: "id", Value: id}, bson.E{Key: "val", Value: "val"}})
			require.NoError(s.t, err)
		}
		return PauseDrainSource{
			Setup: func(srcTable string, dstTable string) *protos.FlowConnectionConfigs {
				insert(srcTable, 1)
				return flowConnConfig(srcTable, dstTable)
			},
			Insert: insert,
			Cols:   fmt.Sprintf("%s,%s", connmongo.DefaultDocumentKeyColumnName, connmongo.DefaultFullDocumentColumnName),
		}
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
		return PauseDrainSource{}
	}
}

func (s APITestSuite) TestPauseDrainFromRunning() {
	RunPauseDrainFromRunning(s.ch, s.pauseDrainSource())
}

func (s APITestSuite) TestPauseDrainFromPaused() {
	RunPauseDrainFromPaused(s.ch, s.pauseDrainSource())
}

func (s APITestSuite) TestPauseDrainInterruptedByPause() {
	RunPauseDrainInterruptedByPause(s.ch, s.pauseDrainSource())
}

func (s APITestSuite) TestPauseDrainRepeated() {
	RunPauseDrainRepeated(s.ch, s.pauseDrainSource())
}

func (s APITestSuite) TestPauseDrainRetriesFailedNormalize() {
	RunPauseDrainRetriesFailedNormalize(s.ch, s.pauseDrainSource())
}
