package e2e

import (
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	mysql_validation "github.com/PeerDB-io/peerdb/flow/pkg/mysql"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

// TableChangesSource adapts one source type to RunTableAddRemoveResync.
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
	name     string
	sourceID string
	dst      string
}

// RunTableAddRemoveResync adds, removes and resyncs a table in one update of a paused mirror, the resync
// also excluding a column. Each table, plus an untouched one, must then hold exactly its source rows.
func RunTableAddRemoveResync(ch ClickHouseSuite, source TableChangesSource) {
	t := ch.T()
	ctx := t.Context()

	newTable := func(name string) *tableChangesTable {
		return &tableChangesTable{vals: map[int]string{}, name: name, sourceID: source.CreateTable(name), dst: AddSuffix(ch, name)}
	}
	insert := func(table *tableChangesTable, id int) {
		val := fmt.Sprintf("%s_%d", table.name, id)
		source.Insert(table.name, id, val)
		table.vals[id] = val
	}
	matches := func(table *tableChangesTable) bool {
		rows, err := ch.GetRows(table.dst, "val")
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

	retained := newTable("arr_retained")
	removed := newTable("arr_removed")
	resynced := newTable("arr_resynced")
	added := newTable("arr_added")
	for _, table := range []*tableChangesTable{retained, removed, resynced, added} {
		insert(table, 1)
	}
	insert(resynced, 2)

	removedMapping := source.Mapping(removed.sourceID, removed.dst)
	resyncedMapping := source.Mapping(resynced.sourceID, resynced.dst)
	connectionGen := FlowConnectionGenerationConfig{
		FlowJobName:   AddSuffix(ch, "arr"),
		TableMappings: []*protos.TableMapping{source.Mapping(retained.sourceID, retained.dst), removedMapping, resyncedMapping},
		Destination:   ch.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(ch)
	flowConnConfig.DoInitialSnapshot = true
	if source.Configure != nil {
		source.Configure(flowConnConfig)
	}

	env := ExecutePeerflow(t, NewTemporalClient(t), flowConnConfig)
	SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	waitSynced := func(reason string, tables ...*tableChangesTable) {
		for _, table := range tables {
			EnvWaitFor(t, env, 4*time.Minute, fmt.Sprintf("%s: %s", table.name, reason), func() bool {
				return matches(table)
			})
		}
	}

	waitSynced("initial snapshot", retained, removed, resynced)
	for _, table := range []*tableChangesTable{retained, removed, resynced} {
		insert(table, 3)
	}
	waitSynced("CDC before the update", retained, removed, resynced)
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

	source.Delete(resynced.name, 1)
	delete(resynced.vals, 1)
	insert(resynced, 4)

	resyncedMapping = source.Exclude(resyncedMapping)
	addedMapping := source.Mapping(added.sourceID, added.dst)
	_, err = api.FlowStateChange(ctx, &protos.FlowStateChangeRequest{
		FlowJobName:        flowConnConfig.FlowJobName,
		RequestedFlowState: protos.FlowStatus_STATUS_RUNNING,
		FlowConfigUpdate: &protos.FlowConfigUpdate{
			Update: &protos.FlowConfigUpdate_CdcFlowConfigUpdate{
				CdcFlowConfigUpdate: &protos.CDCFlowConfigUpdate{
					AdditionalTables: []*protos.TableMapping{addedMapping},
					RemovedTables:    []*protos.TableMapping{removedMapping},
					ResyncTables:     []*protos.TableMapping{resyncedMapping},
				},
			},
		},
	})
	require.NoError(t, err)
	EnvWaitFor(t, env, 5*time.Minute, "running after the update", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	waitSynced("after the update", added, resynced)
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
		insert(table, 5)
	}
	source.Insert(removed.name, 5, "after_removal")
	waitSynced("CDC after the update", retained, resynced, added)
	require.Never(t, func() bool { return !matches(removed) }, 20*time.Second, 2*time.Second,
		"removed table must not receive changes")
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	env.Cancel(ctx)
	RequireEnvCanceled(t, env)
}

func (s APITestSuite) TestTableAddRemoveResync() {
	ctx := s.t.Context()
	source := TableChangesSource{ExcludedColumn: "note"}
	switch src := s.source.(type) {
	case *MongoSource:
		database := src.AdminClient().Database(Schema(s))
		structuredColumns := []*protos.ColumnSetting{
			{SourceName: "val", DestinationType: "Nullable(String)"},
			{SourceName: "note", DestinationType: "Nullable(String)"},
		}
		source.CreateTable = func(table string) string {
			require.NoError(s.t, database.CreateCollection(ctx, table))
			return AttachSchema(s, table)
		}
		source.Mapping = func(sourceTableIdentifier string, dstTable string) *protos.TableMapping {
			return &protos.TableMapping{
				SourceTableIdentifier:      sourceTableIdentifier,
				DestinationTableIdentifier: dstTable,
				StructuredIngestionConfig:  &protos.StructuredIngestionTableConfig{Enabled: true},
				Columns:                    structuredColumns,
			}
		}
		source.Exclude = func(mapping *protos.TableMapping) *protos.TableMapping {
			mapping = proto.CloneOf(mapping)
			mapping.Columns = structuredColumns[:1]
			return mapping
		}
		source.Insert = func(table string, id int, val string) {
			_, err := database.Collection(table).InsertOne(ctx,
				bson.D{{Key: "_id", Value: id}, {Key: "val", Value: val}, {Key: "note", Value: "n"}})
			require.NoError(s.t, err)
		}
		source.Delete = func(table string, id int) {
			res, err := database.Collection(table).DeleteOne(ctx, bson.D{{Key: "_id", Value: id}})
			require.NoError(s.t, err)
			require.Equal(s.t, int64(1), res.DeletedCount)
		}
	case *PostgresSource, *MySqlSource:
		if mySource, isMysql := src.(*MySqlSource); isMysql {
			cmp, err := mySource.CompareServerVersion(ctx, mysql_validation.MySQLMinVersionForBinlogRowMetadata)
			require.NoError(s.t, err)
			if cmp < 0 {
				s.t.Skip("column exclusion requires binlog_row_metadata, not supported by this mysql version")
			}
		}
		source.CreateTable = func(table string) string {
			require.NoError(s.t, s.source.Exec(ctx,
				fmt.Sprintf("CREATE TABLE %s(id int primary key, val text, note text)", AttachSchema(s, table))))
			return AttachSchema(s, table)
		}
		source.Mapping = func(sourceTableIdentifier string, dstTable string) *protos.TableMapping {
			return &protos.TableMapping{SourceTableIdentifier: sourceTableIdentifier, DestinationTableIdentifier: dstTable}
		}
		source.Exclude = func(mapping *protos.TableMapping) *protos.TableMapping {
			mapping = proto.CloneOf(mapping)
			mapping.Exclude = []string{"note"}
			return mapping
		}
		source.Insert = func(table string, id int, val string) {
			require.NoError(s.t, s.source.Exec(ctx,
				fmt.Sprintf("INSERT INTO %s(id, val, note) VALUES (%d, '%s', 'n')", AttachSchema(s, table), id, val)))
		}
		source.Delete = func(table string, id int) {
			require.NoError(s.t, s.source.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = %d", AttachSchema(s, table), id)))
		}
	default:
		require.Fail(s.t, fmt.Sprintf("unknown source type %T", s.source))
	}
	RunTableAddRemoveResync(s.ch, source)
}
