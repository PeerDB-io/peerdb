package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TableChangesSource adapts one source type to the table add, remove and resync scenarios.
type TableChangesSource struct {
	// CreateTable creates a table keyed by an integer id with a val column and ExcludedColumn, and returns
	// its source table identifier.
	CreateTable func(table string) string
	// Mapping returns the mapping replicating a source table into dstTable.
	Mapping func(sourceTableIdentifier string, dstTable string) *protos.TableMapping
	// Exclude returns a copy of mapping that no longer replicates ExcludedColumn.
	Exclude func(mapping *protos.TableMapping) *protos.TableMapping
	// Configure applies source specific settings to the mirror config, if set.
	Configure func(flowConnConfig *protos.FlowConnectionConfigs)
	Insert    func(table string, id int, val string)
	Delete    func(table string, id int)
	// ExcludedColumn is replicated until Exclude drops it from a mapping.
	ExcludedColumn string
}

type tableChangesTable struct {
	// val of each source row, by id
	vals     map[int]string
	source   *TableChangesSource
	name     string
	sourceID string
	dst      string
	ch       ClickHouseSuite
}

func newTableChangesTable(ch ClickHouseSuite, source *TableChangesSource, name string) *tableChangesTable {
	return &tableChangesTable{
		vals:     map[int]string{},
		source:   source,
		name:     name,
		sourceID: source.CreateTable(name),
		dst:      AddSuffix(ch, name),
		ch:       ch,
	}
}

func (table *tableChangesTable) mapping() *protos.TableMapping {
	return table.source.Mapping(table.sourceID, table.dst)
}

func (table *tableChangesTable) insert(id int) {
	val := fmt.Sprintf("%s_%d", table.name, id)
	table.source.Insert(table.name, id, val)
	table.vals[id] = val
}

func (table *tableChangesTable) delete(id int) {
	table.source.Delete(table.name, id)
	delete(table.vals, id)
}

// matches reports whether the destination holds exactly the source rows.
func (table *tableChangesTable) matches() bool {
	t := table.ch.T()
	rows, err := table.ch.GetRows(table.dst, "val")
	if err != nil {
		t.Log(err)
		return false
	}
	actual := make([]string, 0, len(rows.Records))
	for _, row := range rows.Records {
		actual = append(actual, fmt.Sprint(row[0].Value()))
	}
	slices.Sort(actual)
	return slices.Equal(slices.Sorted(maps.Values(table.vals)), actual)
}

func waitForTablesSynced(env WorkflowRun, reason string, tables ...*tableChangesTable) {
	for _, table := range tables {
		EnvWaitFor(table.ch.T(), env, 4*time.Minute, fmt.Sprintf("%s: %s", table.name, reason), table.matches)
	}
}

// RunTableAddRemoveResync adds, removes and resyncs a table in one update of a paused mirror, the resync
// also excluding a column. Each table, plus an untouched one, must then hold exactly its source rows.
func RunTableAddRemoveResync(ch ClickHouseSuite, source TableChangesSource) {
	t := ch.T()
	ctx := t.Context()

	retained := newTableChangesTable(ch, &source, "arr_retained")
	removed := newTableChangesTable(ch, &source, "arr_removed")
	resynced := newTableChangesTable(ch, &source, "arr_resynced")
	added := newTableChangesTable(ch, &source, "arr_added")
	for _, table := range []*tableChangesTable{retained, removed, resynced, added} {
		table.insert(1)
	}
	resynced.insert(2)

	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:   AddSuffix(ch, "arr"),
		TableMappings: []*protos.TableMapping{retained.mapping(), removed.mapping(), resynced.mapping()},
		Destination:   ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(ch)
	flowConnConfig.DoInitialSnapshot = true
	if source.Configure != nil {
		source.Configure(flowConnConfig)
	}
	env := ExecutePeerflow(t, NewTemporalClient(t), flowConnConfig)
	SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	waitForTablesSynced(env, "initial snapshot", retained, removed, resynced)
	for _, table := range []*tableChangesTable{retained, removed, resynced} {
		table.insert(3)
	}
	waitForTablesSynced(env, "CDC before the update", retained, removed, resynced)
	_, err := ch.GetColumnType(resynced.dst, source.ExcludedColumn)
	require.NoError(t, err, "%s is replicated before the resync excludes it", source.ExcludedColumn)

	api, err := NewApiClient()
	require.NoError(t, err)
	_, err = api.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(t, err)
	EnvWaitFor(t, env, 3*time.Minute, "paused before the update", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})
	resynced.delete(1)
	resynced.insert(4)

	resyncedMapping := source.Exclude(resynced.mapping())
	_, err = api.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					AdditionalTables: []*protos.TableMapping{added.mapping()},
					RemovedTables:    []*protos.TableMapping{removed.mapping()},
					ResyncTables:     []*protos.TableMapping{resyncedMapping},
				},
			},
		},
	})
	require.NoError(t, err)
	EnvWaitFor(t, env, 5*time.Minute, "running after the update", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	waitForTablesSynced(env, "after the update", added, resynced)
	// CDC can't drop a destination column, so its absence shows the table was rebuilt with the new mapping
	_, err = ch.GetColumnType(resynced.dst, source.ExcludedColumn)
	require.ErrorIs(t, err, sql.ErrNoRows, "resynced table must not have the excluded %s column", source.ExcludedColumn)
	_, err = ch.GetColumnType(resynced.dst+shared.CDCResyncTableSuffix, "val")
	require.ErrorIs(t, err, sql.ErrNoRows, "the swapped out table must be dropped")

	catalogConfig, err := internal.FetchConfigFromDB(ctx, ch.Catalog(), flowConnConfig.FlowJobName)
	require.NoError(t, err)
	catalogMappings := make(map[string]*protos.TableMapping, len(catalogConfig.TableMappings))
	for _, mapping := range catalogConfig.TableMappings {
		catalogMappings[mapping.SourceTableIdentifier] = mapping
	}
	require.ElementsMatch(t, []string{retained.sourceID, resynced.sourceID, added.sourceID}, slices.Collect(maps.Keys(catalogMappings)))
	require.True(t, proto.Equal(resyncedMapping, catalogMappings[resynced.sourceID]),
		"resync mapping must be persisted in the catalog")

	for _, table := range []*tableChangesTable{retained, resynced, added} {
		table.insert(5)
	}
	source.Insert(removed.name, 5, "after_removal")
	waitForTablesSynced(env, "CDC after the update", retained, resynced, added)
	require.Never(t, func() bool { return !removed.matches() }, 20*time.Second, 2*time.Second,
		"removed table must not receive changes")
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	env.Cancel(ctx)
	RequireEnvCanceled(t, env)
}

// RunTableResyncSkipsPendingBatches pauses a mirror while normalize of the resynced table is stuck, so it
// has synced but not normalized batches. After the resync those batches must not be normalized into the
// new table, but still be normalized into the other table.
func RunTableResyncSkipsPendingBatches(ch ClickHouseSuite, source TableChangesSource) {
	t := ch.T()
	ctx := t.Context()
	if ch.cluster {
		t.Skip("slow materialized view helper is not cluster-aware")
	}

	resynced := newTableChangesTable(ch, &source, "pending_resynced")
	retained := newTableChangesTable(ch, &source, "pending_retained")
	resynced.insert(1)
	retained.insert(1)
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:   AddSuffix(ch, "pending"),
		TableMappings: []*protos.TableMapping{resynced.mapping(), retained.mapping()},
		Destination:   ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(ch)
	flowConnConfig.DoInitialSnapshot = true
	if source.Configure != nil {
		source.Configure(flowConnConfig)
	}
	// one record per batch, so every insert below is its own batch
	flowConnConfig.MaxBatchSize = 1
	flowJobName := flowConnConfig.FlowJobName
	env := ExecutePeerflow(t, NewTemporalClient(t), flowConnConfig)
	SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	waitForTablesSynced(env, "initial snapshot", resynced, retained)

	// query-based CDC sources stage batches per table instead of in a raw table
	rawTablePath := flowConnConfig.GetBigqueryCdcConfig() == nil
	conn, err := connclickhouse.Connect(ctx, nil, ch.Peer().GetClickhouseConfig())
	require.NoError(t, err)
	defer conn.Close()
	countRawRows := func(maxBatchID int64) uint64 {
		var count uint64
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf(
			"SELECT count() FROM %s WHERE _peerdb_destination_table_name = %s AND _peerdb_batch_id <= %d",
			clickhouse.QuoteIdentifier(ch.connector.GetRawTableName(flowJobName)), clickhouse.QuoteLiteral(resynced.dst), maxBatchID,
		)).Scan(&count))
		return count
	}
	batches := func(count func(context.Context, shared.CatalogPool, string) (int64, error)) int64 {
		n, err := count(ctx, ch.Catalog(), flowJobName)
		EnvNoError(t, env, err)
		return n
	}

	// For the raw table path, the first batch is copied into the raw table before normalize gets stuck
	// on its INSERT, later batches stay in S3 stages.
	cleanupSlowInsert, err := ch.CreateSlowInsertViaMV(resynced.dst, 600)
	require.NoError(t, err)
	cleanupSlowInsertOnce := sync.OnceFunc(cleanupSlowInsert)
	defer cleanupSlowInsertOnce()

	resynced.insert(2)
	EnvWaitFor(t, env, 3*time.Minute, "normalize insert into resynced table to be stuck", func() bool {
		var count uint64
		err := conn.QueryRow(ctx, fmt.Sprintf(
			`SELECT count() FROM system.processes WHERE current_database = currentDatabase() AND query ILIKE '%s'`,
			"INSERT INTO%"+resynced.dst+"%")).Scan(&count)
		return err == nil && count > 0
	})
	syncedWhenStuck := batches(syncedBatches)
	if rawTablePath {
		require.Equal(t, uint64(1), countRawRows(syncedWhenStuck))
	}

	resynced.insert(3)
	retained.insert(2)
	EnvWaitFor(t, env, 3*time.Minute, "batches synced after normalize got stuck", func() bool {
		return batches(syncedBatches) >= syncedWhenStuck+2
	})

	api, err := NewApiClient()
	require.NoError(t, err)
	_, err = api.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_PAUSED,
	})
	require.NoError(t, err)
	EnvWaitFor(t, env, 3*time.Minute, "paused before the resync", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})
	cleanupSlowInsertOnce()
	require.Positive(t, batches(pendingBatches), "mirror must be paused with pending batches")
	pendingVals := []string{resynced.vals[2], resynced.vals[3]}

	_, err = api.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					ResyncTables: []*protos.TableMapping{resynced.mapping()},
				},
			},
		},
	})
	require.NoError(t, err)
	EnvWaitFor(t, env, 5*time.Minute, "table resync finished", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	// Normalize only runs after a new batch is synced, which also normalizes the pending batches.
	resynced.insert(4)
	EnvWaitFor(t, env, 5*time.Minute, "pending batches normalized", func() bool {
		return batches(pendingBatches) == 0
	})
	waitForTablesSynced(env, "after resync", resynced, retained)

	// Snapshot rows have _peerdb_version 0, normalized CDC rows have their commit timestamp. The rows of
	// the pending batches must only come from the resync snapshot, the last row comes from CDC.
	quotedPendingVals := make([]string, 0, len(pendingVals))
	for _, val := range pendingVals {
		quotedPendingVals = append(quotedPendingVals, clickhouse.QuoteLiteral(val))
	}
	var pendingRowsNormalized, cdcRowsNormalized uint64
	require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf(
		"SELECT countIf(_peerdb_version > 0 AND val IN (%s)), countIf(_peerdb_version > 0 AND val = %s) FROM %s FINAL",
		strings.Join(quotedPendingVals, ", "), clickhouse.QuoteLiteral(resynced.vals[4]), clickhouse.QuoteIdentifier(resynced.dst),
	)).Scan(&pendingRowsNormalized, &cdcRowsNormalized))
	require.Zero(t, pendingRowsNormalized, "pending batches must not be normalized into the resynced table")
	require.Equal(t, uint64(1), cdcRowsNormalized, "CDC after the resync must be normalized into the resynced table")
	if rawTablePath {
		require.Zero(t, countRawRows(syncedWhenStuck), "pending raw rows of the resynced table must be removed")
	}

	env.Cancel(ctx)
	RequireEnvCanceled(t, env)
}
