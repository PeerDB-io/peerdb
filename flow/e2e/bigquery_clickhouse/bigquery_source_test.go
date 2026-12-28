//go:build tilt

package bigquery_clickhouse

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connbigquery "github.com/PeerDB-io/peerdb/flow/connectors/bigquery"
	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/e2eshared"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	bqvalidate "github.com/PeerDB-io/peerdb/flow/pkg/bigquery"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type bigQuerySource struct {
	conn   *connbigquery.BigQueryConnector
	config *protos.BigqueryConfig
	helper *e2e.BigQueryTestHelper
	client *bigquery.Client
}

type BigQueryClickhouseSuite struct {
	e2e.GenericSuite
}

// trips1kExpectedColumns is an expected BigQuery schema for the trips_1k test table
var trips1kExpectedBQColumns = map[string]string{
	"trip_id":           "INTEGER",
	"vendor_id":         "INTEGER",
	"pickup_datetime":   "TIMESTAMP",
	"dropoff_datetime":  "TIMESTAMP",
	"passenger_count":   "INTEGER",
	"trip_distance":     "FLOAT64",
	"pickup_longitude":  "FLOAT64",
	"pickup_latitude":   "FLOAT64",
	"dropoff_longitude": "FLOAT64",
	"dropoff_latitude":  "FLOAT64",
	"fare_amount":       "FLOAT64",
	"tip_amount":        "FLOAT64",
	"total_amount":      "FLOAT64",
	"payment_type":      "STRING",
	"cab_type":          "STRING",
	"pickup_date":       "DATE",
	"dropoff_date":      "DATE",
}

// trips1kExpectedQValueColumns are expected QValue types for trips_1k test table
var trips1kExpectedQValueColumns = map[string]types.QValueKind{
	"trip_id":           types.QValueKindInt64,
	"vendor_id":         types.QValueKindInt64,
	"pickup_datetime":   types.QValueKindTimestampTZ,
	"dropoff_datetime":  types.QValueKindTimestampTZ,
	"passenger_count":   types.QValueKindInt64,
	"trip_distance":     types.QValueKindFloat64,
	"pickup_longitude":  types.QValueKindFloat64,
	"pickup_latitude":   types.QValueKindFloat64,
	"dropoff_longitude": types.QValueKindFloat64,
	"dropoff_latitude":  types.QValueKindFloat64,
	"fare_amount":       types.QValueKindFloat64,
	"tip_amount":        types.QValueKindFloat64,
	"total_amount":      types.QValueKindFloat64,
	"payment_type":      types.QValueKindString,
	"cab_type":          types.QValueKindString,
	"pickup_date":       types.QValueKindDate,
	"dropoff_date":      types.QValueKindDate,
}

const (
	// precreated data only, tests must not create tables here
	permanentDataset = "do_not_remove_peerdb_source_test_dataset"
	tripsTable       = "trips_1k"
	tripsSourceTable = permanentDataset + "." + tripsTable

	testDataset = "e2e_test_source_dataset"
	// killed runs skip table cleanup
	testDatasetTableExpiration = 24 * time.Hour
)

var (
	ensureTestDatasetOnce sync.Once
	errEnsureTestDataset  error
)

var stagingTestBucket = "gs://peerdb_bigquery_source_test_do_not_remove"

func bigQueryTestStagingPath(s e2e.Suite, path string) string {
	return fmt.Sprintf("%s/%s", stagingTestBucket, e2e.AddSuffix(s, path))
}

func TestBigQueryClickhouseSuite(t *testing.T) {
	e2eshared.RunSuite(t, SetupBigQueryClickhouseSuite)
}

func SetupBigQueryClickhouseSuite(t *testing.T) BigQueryClickhouseSuite {
	t.Helper()
	return BigQueryClickhouseSuite{e2e.SetupClickHouseSuite(t, false, func(t *testing.T) (*bigQuerySource, string, error) {
		t.Helper()
		suffix := "bqch_" + strings.ToLower(common.RandomString(8))
		source, err := setupBigQuerySource(t)
		return source, suffix, err
	})(t)}
}

// setupBigQuerySource initializes the BigQuery source for testing
// This assumes BigQuery config will be provided with access to:
// - `do_not_remove_peerdb_source_test_dataset` dataset
// - tables: `trips_1k` (more will be added as needed)
// - permission to create datasets
// - `gs://peerdb_bigquery_source_test_do_not_remove` bucket is accessible
// with sufficient permissions
func setupBigQuerySource(t *testing.T) (*bigQuerySource, error) {
	t.Helper()

	if v, ok := os.LookupEnv("PEERDB_BIGQUERY_TEST_STAGING_BUCKET"); ok {
		stagingTestBucket = v
	}

	helper, err := e2e.NewBigQueryTestHelper(t, testDataset)
	if err != nil {
		return nil, fmt.Errorf("failed to create BigQuery helper: %w", err)
	}

	bqsa, err := connbigquery.NewBigQueryServiceAccount(helper.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to create BigQueryServiceAccount: %w", err)
	}

	client, err := bqsa.CreateBigQueryClient(t.Context())
	if err != nil {
		return nil, fmt.Errorf("failed to create BigQuery client: %w", err)
	}

	ensureTestDatasetOnce.Do(func() {
		errEnsureTestDataset = ensureTestDataset(t.Context(), client.DatasetInProject(helper.Config.ProjectId, testDataset))
	})
	if errEnsureTestDataset != nil {
		return nil, errEnsureTestDataset
	}

	conn, err := connbigquery.NewBigQueryConnector(t.Context(), helper.Config)
	if err != nil {
		return nil, fmt.Errorf("failed to create BigQuery connector: %w", err)
	}

	return &bigQuerySource{
		conn:   conn,
		config: helper.Config,
		helper: helper,
		client: client,
	}, nil
}

func ensureTestDataset(ctx context.Context, dataset *bigquery.Dataset) error {
	err := dataset.Create(ctx, &bigquery.DatasetMetadata{
		Location:               "US",
		DefaultTableExpiration: testDatasetTableExpiration,
	})
	if apiErr, ok := errors.AsType[*googleapi.Error](err); ok && apiErr.Code == http.StatusConflict {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to create dataset %s: %w", dataset.DatasetID, err)
	}
	return nil
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Connection() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	err := bqConn.ConnectionActive(ctx)
	require.NoError(t, err, "BigQuery connection should be active")

	schemasResp, err := bqConn.GetSchemas(ctx)
	require.NoError(t, err, "should successfully get schemas/datasets")
	require.NotEmpty(t, schemasResp.Schemas, "should have at least one dataset")

	tablesResp, err := bqConn.GetTablesInSchema(ctx, permanentDataset, false)
	require.NoError(t, err, "should successfully get tables in dataset")
	tripsIdx := slices.IndexFunc(tablesResp.Tables, func(table *protos.TableResponse) bool { return table.TableName == tripsTable })
	require.NotEqual(t, -1, tripsIdx, "%s should be listed", tripsTable)
	require.True(t, tablesResp.Tables[tripsIdx].CanMirror)
	require.Equal(t, "359.3 KB", tablesResp.Tables[tripsIdx].TableSize)

	_, err = bqConn.GetTablesInSchema(ctx, e2e.AddSuffix(s, "missing_ds"), false)
	require.Error(t, err, "listing a missing dataset should fail")

	allTablesResp, err := bqConn.GetAllTables(ctx)
	require.NoError(t, err, "should successfully get all tables")
	require.Contains(t, allTablesResp.Tables, tripsSourceTable)
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_CDC_Validation() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	eventsConfig := &protos.FlowConnectionConfigsCore_BigqueryCdcConfig{
		BigqueryCdcConfig: &protos.BigqueryCdcConfig{
			ReplicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
		},
	}
	flowConfig := &protos.FlowConnectionConfigsCore{
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: "trips_1k_dst",
				Engine:                     protos.TableEngine_CH_ENGINE_MERGE_TREE,
				BigqueryCdcEventsFunction:  protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
			},
		},
		SnapshotStagingPath:   bigQueryTestStagingPath(s, "test"),
		DoInitialSnapshot:     true,
		InitialSnapshotOnly:   false,
		SourceConnectorConfig: eventsConfig,
	}

	t.Run("rejects an unspecified replication mode", func(t *testing.T) {
		flowConfig.SourceConnectorConfig = nil
		defer func() { flowConfig.SourceConnectorConfig = eventsConfig }()

		err := bqConn.ValidateMirrorSource(ctx, flowConfig)
		require.Error(t, err, "a CDC mirror must pick a replication mode explicitly")
		require.Contains(t, err.Error(), "invalid replication mode")
	})

	t.Run("CDC now supported", func(t *testing.T) {
		err := bqConn.ValidateMirrorSource(ctx, flowConfig)
		require.NoError(t, err, "CDC should be allowed now that chunk 3 replaced the blanket rejection")
	})

	t.Run("snapshot staging access probe is cleaned up", func(t *testing.T) {
		objectsBefore, err := source.helper.CountObjectsInGCSPath(ctx, flowConfig.SnapshotStagingPath)
		require.NoError(t, err, "should count staging objects before validation")

		err = bqConn.ValidateMirrorSource(ctx, flowConfig)
		require.NoError(t, err, "snapshot validation should verify GCS object access")

		objectsAfter, err := source.helper.CountObjectsInGCSPath(ctx, flowConfig.SnapshotStagingPath)
		require.NoError(t, err, "should count staging objects after validation")
		require.Equal(t, objectsBefore, objectsAfter, "snapshot validation should delete its GCS access-check object")
	})

	t.Run("CDC-only mirror does not require a staging bucket", func(t *testing.T) {
		flowConfig.SnapshotStagingPath = ""
		flowConfig.DoInitialSnapshot = false
		defer func() {
			flowConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, "test")
			flowConfig.DoInitialSnapshot = true
		}()

		err := bqConn.ValidateMirrorSource(ctx, flowConfig)
		require.NoError(t, err, "CDC-only mirrors don't stage to GCS, so no staging bucket should be required")
	})

	t.Run("CHANGES mode requires enable_change_history", func(t *testing.T) {
		for _, tableMapping := range flowConfig.TableMappings {
			tableMapping.BigqueryCdcEventsFunction = protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES
		}
		defer func() {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.BigqueryCdcEventsFunction = protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
			}
		}()

		err := bqConn.ValidateMirrorSource(ctx, flowConfig)
		require.Error(t, err, "CHANGES mode should reject a table without enable_change_history set")
		require.Contains(t, err.Error(), "enable_change_history")
	})

	t.Run("QUERY replication mode", func(t *testing.T) {
		flowConfig.SourceConnectorConfig = &protos.FlowConnectionConfigsCore_BigqueryCdcConfig{
			BigqueryCdcConfig: &protos.BigqueryCdcConfig{
				ReplicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY,
			},
		}
		defer func() { flowConfig.SourceConnectorConfig = eventsConfig }()

		t.Run("requires a watermark column", func(t *testing.T) {
			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.Error(t, err, "QUERY mode should reject a table with no watermark_column set")
			require.Contains(t, err.Error(), "watermark_column")
		})

		t.Run("rejects a non-timestamp watermark column", func(t *testing.T) {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.QueryCdcWatermarkColumn = "trip_id" // INTEGER
			}
			defer func() {
				for _, tableMapping := range flowConfig.TableMappings {
					tableMapping.QueryCdcWatermarkColumn = ""
				}
			}()

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.Error(t, err, "QUERY mode should reject a watermark column that isn't TIMESTAMP")
			require.Contains(t, err.Error(), "must be TIMESTAMP")
		})

		t.Run("rejects a watermark column that is excluded from replication", func(t *testing.T) {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.QueryCdcWatermarkColumn = "pickup_datetime"
				tableMapping.Exclude = []string{"pickup_datetime"}
			}
			defer func() {
				for _, tableMapping := range flowConfig.TableMappings {
					tableMapping.QueryCdcWatermarkColumn = ""
					tableMapping.Exclude = nil
				}
			}()

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.Error(t, err, "QUERY mode should reject a watermark column excluded from replication")
			require.Contains(t, err.Error(), "excluded from replication")
		})

		t.Run("accepts a TIMESTAMP watermark column", func(t *testing.T) {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.QueryCdcWatermarkColumn = "pickup_datetime"
			}
			defer func() {
				for _, tableMapping := range flowConfig.TableMappings {
					tableMapping.QueryCdcWatermarkColumn = ""
				}
			}()

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.NoError(t, err)
		})

		keylessTableName := e2e.AddSuffix(s, "source_validation_no_pkey")
		keylessTableFQN := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, keylessTableName)
		err := source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (trip_id INT64, pickup_datetime TIMESTAMP)",
			quoteBigQueryTableFQN(keylessTableFQN)))
		require.NoError(t, err)
		t.Cleanup(func() {
			table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(keylessTableName)
			if err := table.Delete(context.Background()); err != nil {
				t.Logf("Warning: failed to delete test table %s: %v", keylessTableName, err)
			}
		})
		keylessSourceIdentifier := source.config.DatasetId + "." + keylessTableName

		t.Run("requires an ordering key for ReplacingMergeTree", func(t *testing.T) {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.SourceTableIdentifier = keylessSourceIdentifier
				tableMapping.QueryCdcWatermarkColumn = "pickup_datetime"
				tableMapping.Engine = protos.TableEngine_CH_ENGINE_REPLACING_MERGE_TREE
			}
			defer func() {
				for _, tableMapping := range flowConfig.TableMappings {
					tableMapping.SourceTableIdentifier = tripsSourceTable
					tableMapping.QueryCdcWatermarkColumn = ""
					tableMapping.Engine = protos.TableEngine_CH_ENGINE_MERGE_TREE
				}
			}()

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.ErrorContains(t, err, "empty sort key is not supported")
		})

		t.Run("accepts an explicit ordering key for ReplacingMergeTree", func(t *testing.T) {
			for _, tableMapping := range flowConfig.TableMappings {
				tableMapping.SourceTableIdentifier = keylessSourceIdentifier
				tableMapping.QueryCdcWatermarkColumn = "pickup_datetime"
				tableMapping.Engine = protos.TableEngine_CH_ENGINE_REPLACING_MERGE_TREE
				tableMapping.Columns = []*protos.ColumnSetting{{SourceName: "trip_id", Ordering: 1}}
			}
			defer func() {
				for _, tableMapping := range flowConfig.TableMappings {
					tableMapping.SourceTableIdentifier = tripsSourceTable
					tableMapping.QueryCdcWatermarkColumn = ""
					tableMapping.Engine = protos.TableEngine_CH_ENGINE_MERGE_TREE
					tableMapping.Columns = nil
				}
			}()

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.NoError(t, err)
		})
	})
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Staging_Path_Required() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	flowConfig := &protos.FlowConnectionConfigsCore{
		InitialSnapshotOnly: true,
		DoInitialSnapshot:   true,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: "trips_1k_dst",
			},
		},
		SnapshotStagingPath: "", // empty
	}

	err := bqConn.ValidateMirrorSource(ctx, flowConfig)
	require.Error(t, err, "should fail when staging path is not provided")
	require.Contains(t, err.Error(), "snapshot bucket is required", "error should mention staging path requirement")
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Staging_Path_Invalid_Format() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	invalidPaths := []string{
		"not-a-gcs-path",
		"http://example.com/path",
		"s3://bucket/path", // S3, not GCS
		"gs://",            // Missing bucket and path
		"bucket/path",      // Missing gs:// prefix
	}

	for _, invalidPath := range invalidPaths {
		t.Run("Invalid Staging Path: "+invalidPath, func(t *testing.T) {
			flowConfig := &protos.FlowConnectionConfigsCore{
				InitialSnapshotOnly: true,
				DoInitialSnapshot:   true,
				TableMappings: []*protos.TableMapping{
					{
						SourceTableIdentifier:      tripsSourceTable,
						DestinationTableIdentifier: "trips_1k_dst",
					},
				},
				SnapshotStagingPath: invalidPath,
			}

			err := bqConn.ValidateMirrorSource(ctx, flowConfig)
			require.Error(t, err, "should fail with invalid staging path: %s", invalidPath)
			require.Contains(t, err.Error(), "invalid snapshot bucket", "error should mention invalid staging path for: %s", invalidPath)
		})
	}
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Staging_Path_Inaccessible() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	flowConfig := &protos.FlowConnectionConfigsCore{
		InitialSnapshotOnly: true,
		DoInitialSnapshot:   true,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: "trips_1k_dst",
			},
		},
		SnapshotStagingPath: "gs://nonexistent-bucket-peerdb-test-12345/path",
	}

	err := bqConn.ValidateMirrorSource(ctx, flowConfig)
	require.Error(t, err, "should fail with inaccessible bucket")
	require.Contains(t, err.Error(), "failed to access staging bucket", "error should mention staging path access failure")
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Invalid_Table_Mappings() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	flowConfig := &protos.FlowConnectionConfigsCore{
		InitialSnapshotOnly: true,
		DoInitialSnapshot:   true,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      source.config.DatasetId + ".nonexistent_table",
				DestinationTableIdentifier: "nonexistent_dst",
			},
		},
		SnapshotStagingPath: bigQueryTestStagingPath(s, "test"),
	}

	err := bqConn.ValidateMirrorSource(ctx, flowConfig)
	require.Error(t, err, "should fail with non-existent table")
	missing, ok := errors.AsType[*common.SourceTablesMissingError](err)
	require.True(t, ok, "expected SourceTableMissingError, got %T: %v", err, err)
	require.Len(t, missing.Tables, 1)
	require.Equal(t, source.config.DatasetId, missing.Tables[0].Namespace)
	require.Equal(t, "nonexistent_table", missing.Tables[0].Table)
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_ValidateMirrorSource_Success() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	flowConfig := &protos.FlowConnectionConfigsCore{
		InitialSnapshotOnly: true,
		DoInitialSnapshot:   true,
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: "trips_1k_dst",
			},
		},
		SnapshotStagingPath: bigQueryTestStagingPath(s, "test"),
	}

	err := bqConn.ValidateMirrorSource(ctx, flowConfig)
	require.NoError(t, err, "should succeed with valid configuration")
}

// Test_BigQuery_Source_Validation_Multiple_Tables validates tables with
// different schemas across two datasets in one mirror, covering the
// per-dataset INFORMATION_SCHEMA lookup and the batched data-access dry-run.
func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Validation_Multiple_Tables() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn
	mainDataset := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId)

	mainDatasetMeta, err := mainDataset.Metadata(ctx)
	require.NoError(t, err)
	otherDatasetID := e2e.AddSuffix(s, "validation_ds")
	otherDataset := source.client.DatasetInProject(source.config.ProjectId, otherDatasetID)
	require.NoError(t, otherDataset.Create(ctx, &bigquery.DatasetMetadata{Location: mainDatasetMeta.Location}))
	t.Cleanup(func() {
		if err := otherDataset.DeleteWithContents(context.Background()); err != nil {
			t.Logf("Warning: failed to delete test dataset %s: %v", otherDatasetID, err)
		}
	})

	createTable := func(dataset *bigquery.Dataset, name string, md *bigquery.TableMetadata) string {
		table := dataset.Table(e2e.AddSuffix(s, name))
		require.NoError(t, table.Create(ctx, md), "should create table %s", table.TableID)
		t.Cleanup(func() {
			if err := table.Delete(context.Background()); err != nil {
				t.Logf("Warning: failed to delete test table %s: %v", table.TableID, err)
			}
		})
		return table.DatasetID + "." + table.TableID
	}

	simpleTable := createTable(mainDataset, "validation_simple", &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "name", Type: bigquery.StringFieldType},
		},
	})
	compositePKTable := createTable(mainDataset, "validation_composite_pk", &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "v", Type: bigquery.StringFieldType},
			{Name: "id2", Type: bigquery.IntegerFieldType},
			{Name: "id1", Type: bigquery.IntegerFieldType},
		},
		TableConstraints: &bigquery.TableConstraints{PrimaryKey: &bigquery.PrimaryKey{Columns: []string{"id1", "id2"}}},
	})
	// Ingestion-time partitioning adds the hidden _PARTITIONTIME pseudo column.
	partitionedTable := createTable(mainDataset, "validation_partitioned", &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "a", Type: bigquery.StringFieldType, MaxLength: 10},
			{Name: "b", Type: bigquery.NumericFieldType, Precision: 10, Scale: 2},
			{Name: "c", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "items", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
				{Name: "x", Type: bigquery.IntegerFieldType},
			}},
		},
		TimePartitioning: &bigquery.TimePartitioning{Type: bigquery.DayPartitioningType},
		Clustering:       &bigquery.Clustering{Fields: []string{"c", "a"}},
	})
	otherDatasetTable := createTable(otherDataset, "validation_other", &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "ts", Type: bigquery.TimestampFieldType},
			{Name: "payload", Type: bigquery.JSONFieldType},
		},
	})

	otherDatasetView := createTable(otherDataset, "validation_view", &bigquery.TableMetadata{
		ViewQuery: fmt.Sprintf("SELECT ts FROM `%s`", otherDatasetTable),
	})

	noColumnsTable := createTable(otherDataset, "validation_no_columns", &bigquery.TableMetadata{})

	t.Run("GetTablesInSchema lists views and tables without rows or columns", func(t *testing.T) {
		resp, err := bqConn.GetTablesInSchema(ctx, otherDatasetID, false)
		require.NoError(t, err)
		listed := make(map[string]string, len(resp.Tables))
		for _, table := range resp.Tables {
			require.True(t, table.CanMirror)
			listed[otherDatasetID+"."+table.TableName] = table.TableSize
		}
		require.Equal(t, map[string]string{
			otherDatasetTable: "0 B", otherDatasetView: "0 B", noColumnsTable: "0 B",
		}, listed)
	})

	resolve := func(identifier string) bqvalidate.DatasetTable {
		dt, err := bqvalidate.ResolveDatasetTable(identifier, source.config.DatasetId)
		require.NoError(t, err)
		return dt
	}

	t.Run("GetTables reads columns, keys and types", func(t *testing.T) {
		tables, err := bqvalidate.GetTables(ctx, source.client, source.config.ProjectId, []bqvalidate.DatasetTable{
			resolve(simpleTable), resolve(compositePKTable), resolve(partitionedTable), resolve(otherDatasetTable),
		})
		require.NoError(t, err)
		require.Len(t, tables, 4)

		simple := tables[resolve(simpleTable)]
		require.Equal(t, []string{"id", "name"}, simple.ColumnNames)
		require.False(t, simple.HasPrimaryKey())
		require.Equal(t, bqvalidate.ColumnInfo{
			Type: bigquery.IntegerFieldType, DataType: "INT64", IsNullable: false,
		}, simple.Columns["id"])

		compositePK := tables[resolve(compositePKTable)]
		require.Equal(t, []string{"v", "id2", "id1"}, compositePK.ColumnNames)
		require.Equal(t, []string{"id1", "id2"}, compositePK.PrimaryKey, "primary key must keep constraint order")
		require.True(t, compositePK.Columns["id1"].IsPK)
		require.False(t, compositePK.Columns["v"].IsPK)

		partitioned := tables[resolve(partitionedTable)]
		require.Equal(t, []string{"a", "b", "c", "items"}, partitioned.ColumnNames, "pseudo columns must be excluded")
		require.Equal(t, []string{"c", "a"}, partitioned.ClusteringKeys, "clustering keys must keep clustering order")
		require.Equal(t, "STRING(10)", partitioned.Columns["a"].DataType)
		require.Equal(t, "NUMERIC(10, 2)", partitioned.Columns["b"].DataType)
		require.Equal(t, bqvalidate.ColumnInfo{
			Type: bigquery.RecordFieldType, DataType: "ARRAY<STRUCT<x INT64>>", IsRepeated: true,
		}, partitioned.Columns["items"])

		other := tables[resolve(otherDatasetTable)]
		require.Equal(t, []string{"ts", "payload"}, other.ColumnNames)
		require.Equal(t, bigquery.TimestampFieldType, other.Columns["ts"].Type)
	})

	newFlowConfig := func(mappings ...*protos.TableMapping) *protos.FlowConnectionConfigsCore {
		return &protos.FlowConnectionConfigsCore{
			InitialSnapshotOnly: true,
			DoInitialSnapshot:   true,
			TableMappings:       mappings,
			SnapshotStagingPath: bigQueryTestStagingPath(s, "test"),
		}
	}
	// The default engine (ReplacingMergeTree) needs a sort key, which keyless test tables lack.
	mapping := func(source string) *protos.TableMapping {
		return &protos.TableMapping{
			SourceTableIdentifier:      source,
			DestinationTableIdentifier: strings.ReplaceAll(source, ".", "_"),
			Engine:                     protos.TableEngine_CH_ENGINE_MERGE_TREE,
		}
	}

	t.Run("accepts tables with different schemas across datasets", func(t *testing.T) {
		compositePKMapping := mapping(compositePKTable)
		compositePKMapping.Engine = protos.TableEngine_CH_ENGINE_REPLACING_MERGE_TREE
		err := bqConn.ValidateMirrorSource(ctx, newFlowConfig(
			mapping(tripsSourceTable),
			mapping(simpleTable),
			compositePKMapping,
			mapping(partitionedTable),
			mapping(otherDatasetTable),
		))
		require.NoError(t, err)
	})

	t.Run("rejects excluding every real column of a partitioned table", func(t *testing.T) {
		partitionedMapping := mapping(partitionedTable)
		partitionedMapping.Exclude = []string{"a", "b", "c", "items"}
		err := bqConn.ValidateMirrorSource(ctx, newFlowConfig(mapping(simpleTable), partitionedMapping))
		require.ErrorContains(t, err, "all columns are excluded")
	})

	t.Run("rejects a table without columns", func(t *testing.T) {
		err := bqConn.ValidateMirrorSource(ctx, newFlowConfig(mapping(simpleTable), mapping(noColumnsTable)))
		require.ErrorContains(t, err, "has no columns")
	})

	t.Run("reports every missing table and dataset", func(t *testing.T) {
		missingDataset := e2e.AddSuffix(s, "missing_ds")
		err := bqConn.ValidateMirrorSource(ctx, newFlowConfig(
			mapping(simpleTable),
			mapping(source.config.DatasetId+".missing_b"),
			mapping(otherDatasetTable),
			mapping(missingDataset+".t"),
			mapping(source.config.DatasetId+".missing_a"),
		))
		missing, ok := errors.AsType[*common.SourceTablesMissingError](err)
		require.True(t, ok, "expected SourceTablesMissingError, got %T: %v", err, err)
		require.ElementsMatch(t, []common.QualifiedTable{
			{Namespace: source.config.DatasetId, Table: "missing_a"},
			{Namespace: source.config.DatasetId, Table: "missing_b"},
			{Namespace: missingDataset, Table: "t"},
		}, missing.Tables)
	})
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Get_Columns() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	columnsResp, err := bqConn.GetColumns(ctx, 0, permanentDataset, tripsTable)
	require.NoError(t, err, "should successfully get columns from trips_1k")
	require.NotNil(t, columnsResp, "columns response should not be nil")
	require.NotEmpty(t, columnsResp.Columns, "should have at least one column")

	typeMap := make(map[string]string, len(columnsResp.Columns))
	qKindMap := make(map[string]types.QValueKind, len(columnsResp.Columns))
	for _, col := range columnsResp.Columns {
		require.NotEmpty(t, col.Name, "column name should not be empty")
		require.NotEmpty(t, col.Type, "column type should not be empty")
		require.NotEmpty(t, col.Qkind, "column QKind should not be empty")
		typeMap[col.Name] = col.Type
		qKindMap[col.Name] = types.QValueKind(col.Qkind)
	}

	for colName, expectedType := range trips1kExpectedBQColumns {
		actualType, exists := typeMap[colName]
		require.True(t, exists, "column %s should exist", colName)
		require.Equal(t, expectedType, actualType, "column %s should have type %s", colName, expectedType)
	}

	for colName, expectedType := range trips1kExpectedQValueColumns {
		actualType, exists := qKindMap[colName]
		require.True(t, exists, "column %s should exist", colName)
		require.Equal(t, expectedType, actualType, "column %s should have type %s", colName, expectedType)
	}
}

func (s BigQueryClickhouseSuite) Test_BigQuery_Source_Get_Table_Schema() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	bqConn := source.conn

	tableMappings := []*protos.TableMapping{
		{
			SourceTableIdentifier:      tripsSourceTable,
			DestinationTableIdentifier: "trips_1k_dst",
		},
	}

	schemas, err := bqConn.GetTableSchema(ctx, map[string]string{}, 0, protos.TypeSystem_Q, tableMappings)
	require.NoError(t, err, "should successfully get table schema")
	require.NotNil(t, schemas, "schemas should not be nil")
	require.Len(t, schemas, 1, "should have one table schema")

	tableSchema := schemas[tripsSourceTable]
	require.NotNil(t, tableSchema, "table schema should not be nil")
	require.NotEmpty(t, tableSchema.Columns, "should have columns")
	require.Equal(t, protos.TypeSystem_Q, tableSchema.System, "should use Q type system")

	pkColumns := tableSchema.PrimaryKeyColumns
	require.NotNil(t, pkColumns, "primary key columns should not be nil")
	require.Contains(t, pkColumns, "trip_id", "trip_id should be part of primary key columns")

	columnMap := make(map[string]types.QValueKind)
	for _, col := range tableSchema.Columns {
		require.NotEmpty(t, col.Name, "column name should not be empty")
		require.NotEmpty(t, col.Type, "column type should not be empty")
		columnMap[col.Name] = types.QValueKind(col.Type)
	}

	for colName, expectedType := range trips1kExpectedQValueColumns {
		actualType, exists := columnMap[colName]
		require.True(t, exists, "column %s should exist", colName)
		require.Equal(t, expectedType, actualType, "column %s should have QValue type %s", colName, expectedType)
	}
}

func (s BigQueryClickhouseSuite) Test_Trips_Flow() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := tripsTable
	dstTable := "trips_1k_dst"

	t.Logf("ClickHouse database: %s", s.Peer().Config.(*protos.Peer_ClickhouseConfig).ClickhouseConfig.Database)

	count, err := source.helper.CountRowsWithDataset(ctx, permanentDataset, srcTable, "")
	require.NoError(t, err, "should be able to count rows in source table")
	require.Positive(t, count, "source table should have data")
	t.Logf("Source table %s has %d rows", srcTable, count)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(
		env,
		s,
		"initial load to match",
		srcTable,
		dstTable,
		"trip_id,vendor_id,passenger_count,trip_distance,fare_amount",
	)

	e2e.EnvWaitForFinished(t, env, 3*time.Minute)

	apiClient, err := e2e.NewApiClient()
	require.NoError(t, err)

	statusResp, err := apiClient.MirrorStatus(ctx, &protos.MirrorStatusRequest{
		FlowJobName:     flowConnConfig.FlowJobName,
		IncludeFlowInfo: true,
	})
	require.NoError(t, err)

	cdcStatus := statusResp.GetCdcStatus()
	require.NotNil(t, cdcStatus)
	require.NotNil(t, cdcStatus.SnapshotStatus)
	require.NotEmpty(t, cdcStatus.SnapshotStatus.Clones)

	var totalRowsSynced int64
	for _, clone := range cdcStatus.SnapshotStatus.Clones {
		totalRowsSynced += clone.NumRowsSynced
	}
	require.Equal(t, int64(count), totalRowsSynced,
		"total NumRowsSynced across clones should equal source row count")

	totalRowsResp, err := apiClient.TotalRowsSyncedByMirror(ctx, &protos.TotalRowsSyncedByMirrorRequest{
		FlowJobName: flowConnConfig.FlowJobName,
	})
	require.NoError(t, err)
	require.Equal(t, int64(count), totalRowsResp.TotalCountInitialLoad,
		"TotalCountInitialLoad should equal source row count")
}

func (s BigQueryClickhouseSuite) Test_Trips_Flow_Small_Partitions() {
	t := s.T()

	source := s.Source().(*bigQuerySource)
	srcTable := tripsTable
	dstTable := "trips_1k_dst_small_partitions"

	t.Logf("ClickHouse database: %s", s.Peer().Config.(*protos.Peer_ClickhouseConfig).ClickhouseConfig.Database)

	count, err := source.helper.CountRowsWithDataset(t.Context(), permanentDataset, srcTable, "")
	require.NoError(t, err, "should be able to count rows in source table")
	require.Positive(t, count, "source table should have data")
	t.Logf("Source table %s has %d rows", srcTable, count)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      tripsSourceTable,
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable)
	flowConnConfig.SnapshotNumRowsPerPartition = 10 // 1000 rows / 10 = 100 partitions
	flowConnConfig.SnapshotMaxParallelWorkers = 10

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(
		env,
		s,
		"initial load to match",
		srcTable,
		dstTable,
		"trip_id,vendor_id,passenger_count,trip_distance,fare_amount",
	)

	env.Cancel(t.Context())
}

func (s BigQueryClickhouseSuite) Test_Types() {
	t := s.T()
	ctx := t.Context()

	t.Logf("ClickHouse database: %s", s.Peer().Config.(*protos.Peer_ClickhouseConfig).ClickhouseConfig.Database)

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "test_types")
	dstTable := srcTable + "_dst"

	t.Logf("Creating test table %s with all supported types", srcTable)

	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "str_col", Type: bigquery.StringFieldType, Required: false},
		{Name: "bytes_col", Type: bigquery.BytesFieldType, Required: false},
		{Name: "int_col", Type: bigquery.IntegerFieldType, Required: false},
		{Name: "float_col", Type: bigquery.FloatFieldType, Required: false},
		{Name: "bool_col", Type: bigquery.BooleanFieldType, Required: false},
		{Name: "ts_col", Type: bigquery.TimestampFieldType, Required: false},
		{Name: "date_col", Type: bigquery.DateFieldType, Required: false},
		{Name: "time_col", Type: bigquery.TimeFieldType, Required: false},
		{Name: "numeric_col", Type: bigquery.NumericFieldType, Required: false, Precision: 38, Scale: 9},
		{Name: "bignumeric_col", Type: bigquery.BigNumericFieldType, Required: false, Precision: 76, Scale: 38},
		{Name: "geography_col", Type: bigquery.GeographyFieldType, Required: false},
		{Name: "array_str", Type: bigquery.StringFieldType, Repeated: true},
		{Name: "array_int", Type: bigquery.IntegerFieldType, Repeated: true},
		{Name: "array_float", Type: bigquery.FloatFieldType, Repeated: true},
		{Name: "array_bool", Type: bigquery.BooleanFieldType, Repeated: true},
		{Name: "array_ts", Type: bigquery.TimestampFieldType, Repeated: true},
		{Name: "array_date", Type: bigquery.DateFieldType, Repeated: true},
		{Name: "datetime_col", Type: bigquery.DateTimeFieldType, Required: false},
		{Name: "record_col", Type: bigquery.RecordFieldType, Required: false, Schema: bigquery.Schema{
			{Name: "nested_str", Type: bigquery.StringFieldType},
			{Name: "nested_int", Type: bigquery.IntegerFieldType},
			{Name: "nested_bool", Type: bigquery.BooleanFieldType},
		}},
		{Name: "array_record", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
			{Name: "item_name", Type: bigquery.StringFieldType},
			{Name: "item_count", Type: bigquery.IntegerFieldType},
		}},
	}

	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
	err := table.Create(ctx, &bigquery.TableMetadata{
		Schema: schema,
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{
				Columns: []string{"id"},
			},
		},
	})
	require.NoError(t, err, "should create table successfully")

	defer func() {
		if err := table.Delete(ctx); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	}()

	type NestedRecord struct {
		NestedStr  string `bigquery:"nested_str"`
		NestedInt  int64  `bigquery:"nested_int"`
		NestedBool bool   `bigquery:"nested_bool"`
	}

	type ArrayRecordItem struct {
		ItemName  string `bigquery:"item_name"`
		ItemCount int64  `bigquery:"item_count"`
	}

	type TestRow struct {
		RecordCol     *NestedRecord          `bigquery:"record_col"`
		BignumericCol *big.Rat               `bigquery:"bignumeric_col"`
		NumericCol    *big.Rat               `bigquery:"numeric_col"`
		TsCol         bigquery.NullTimestamp `bigquery:"ts_col"`
		ArrayBool     []bool                 `bigquery:"array_bool"`
		ArrayFloat    []float64              `bigquery:"array_float"`
		ArrayRecord   []ArrayRecordItem      `bigquery:"array_record"`
		StrCol        bigquery.NullString    `bigquery:"str_col"`
		ArrayDate     []civil.Date           `bigquery:"array_date"`
		ArrayTs       []time.Time            `bigquery:"array_ts"`
		BytesCol      []byte                 `bigquery:"bytes_col"`
		GeographyCol  bigquery.NullGeography `bigquery:"geography_col"`
		ArrayStr      []string               `bigquery:"array_str"`
		ArrayInt      []int64                `bigquery:"array_int"`
		DatetimeCol   bigquery.NullDateTime  `bigquery:"datetime_col"`
		TimeCol       bigquery.NullTime      `bigquery:"time_col"`
		DateCol       bigquery.NullDate      `bigquery:"date_col"`
		IntCol        bigquery.NullInt64     `bigquery:"int_col"`
		FloatCol      bigquery.NullFloat64   `bigquery:"float_col"`
		ID            int64                  `bigquery:"id"`
		BoolCol       bigquery.NullBool      `bigquery:"bool_col"`
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	testData := []TestRow{
		{
			ID:       1,
			StrCol:   bigquery.NullString{StringVal: "test string", Valid: true},
			BytesCol: []byte("test bytes"),
			IntCol:   bigquery.NullInt64{Int64: 42, Valid: true},
			FloatCol: bigquery.NullFloat64{Float64: 3.14159, Valid: true},
			BoolCol:  bigquery.NullBool{Bool: true, Valid: true},
			TsCol:    bigquery.NullTimestamp{Timestamp: now, Valid: true},
			DatetimeCol: bigquery.NullDateTime{
				DateTime: civil.DateTime{
					Date: civil.Date{Year: 2024, Month: 1, Day: 15},
					Time: civil.Time{Hour: 14, Minute: 30, Second: 0},
				}, Valid: true,
			},
			DateCol:       bigquery.NullDate{Date: civil.DateOf(time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC)), Valid: true},
			TimeCol:       bigquery.NullTime{Time: civil.TimeOf(time.Date(0, 1, 1, 14, 30, 0, 0, time.UTC)), Valid: true},
			NumericCol:    big.NewRat(12345, 100),                                                      // 123.45
			BignumericCol: big.NewRat(9876543, 1000),                                                   // 9876.543
			GeographyCol:  bigquery.NullGeography{GeographyVal: "POINT(-122.084 37.422)", Valid: true}, // Google HQ
			ArrayStr:      []string{"foo", "bar", "baz"},
			ArrayInt:      []int64{1, 2, 3, 4, 5},
			ArrayFloat:    []float64{1.1, 2.2, 3.3},
			ArrayBool:     []bool{true, false, true},
			ArrayTs:       []time.Time{now, now.Add(-time.Hour), now.Add(-24 * time.Hour)},
			ArrayDate: []civil.Date{
				civil.DateOf(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)),
				civil.DateOf(time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)),
				civil.DateOf(time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC)),
			},
			RecordCol: &NestedRecord{
				NestedStr:  "nested value",
				NestedInt:  100,
				NestedBool: true,
			},
			ArrayRecord: []ArrayRecordItem{
				{ItemName: "item1", ItemCount: 10},
				{ItemName: "item2", ItemCount: 20},
			},
		},
		{
			ID:       2,
			StrCol:   bigquery.NullString{StringVal: "another string", Valid: true},
			IntCol:   bigquery.NullInt64{Int64: -999, Valid: true},
			FloatCol: bigquery.NullFloat64{Float64: -2.71828, Valid: true},
			BoolCol:  bigquery.NullBool{Bool: false, Valid: true},
			TsCol:    bigquery.NullTimestamp{Timestamp: now.Add(-48 * time.Hour), Valid: true},
			DatetimeCol: bigquery.NullDateTime{
				DateTime: civil.DateTime{
					Date: civil.Date{Year: 2023, Month: 12, Day: 31},
					Time: civil.Time{Hour: 23, Minute: 59, Second: 59},
				}, Valid: true,
			},
			DateCol:      bigquery.NullDate{Date: civil.DateOf(time.Date(2023, 12, 31, 0, 0, 0, 0, time.UTC)), Valid: true},
			TimeCol:      bigquery.NullTime{Time: civil.TimeOf(time.Date(0, 1, 1, 9, 15, 30, 0, time.UTC)), Valid: true},
			ArrayStr:     []string{"single"},
			ArrayInt:     []int64{},
			ArrayFloat:   []float64{0.0},
			ArrayBool:    []bool{false},
			GeographyCol: bigquery.NullGeography{},
			ArrayRecord:  []ArrayRecordItem{},
		},
		{
			ID:       3,
			StrCol:   bigquery.NullString{StringVal: "", Valid: true}, // Empty string, not NULL
			IntCol:   bigquery.NullInt64{Int64: 0, Valid: true},
			FloatCol: bigquery.NullFloat64{Float64: 0.0, Valid: true},
			BoolCol:  bigquery.NullBool{Bool: false, Valid: true},
			TsCol:    bigquery.NullTimestamp{Timestamp: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), Valid: true},
			DatetimeCol: bigquery.NullDateTime{
				DateTime: civil.DateTime{
					Date: civil.Date{Year: 2000, Month: 1, Day: 1},
					Time: civil.Time{Hour: 0, Minute: 0, Second: 0},
				}, Valid: true,
			},
			DateCol:  bigquery.NullDate{Date: civil.DateOf(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)), Valid: true},
			TimeCol:  bigquery.NullTime{Time: civil.TimeOf(time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)), Valid: true},
			ArrayStr: []string{},
			ArrayInt: []int64{-1, 0, 1},
			ArrayDate: []civil.Date{
				civil.DateOf(time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)),
			},
		},
	}

	inserter := table.Inserter()
	err = inserter.Put(ctx, testData)
	require.NoError(t, err, "should insert test data successfully")

	time.Sleep(2 * time.Second)

	count, err := source.helper.CountRowsWithDataset(ctx, source.config.DatasetId, srcTable, "")
	require.NoError(t, err, "should be able to count rows")
	require.Equal(t, len(testData), count, "should have inserted all test rows")
	t.Logf("Inserted %d rows into source table", count)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable),
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)

	// Streaming inserts can take seconds to become visible to queries, so keep re-reading the source.
	e2e.EnvWaitForEqualTablesWithNames(env, s, "all types replicated", srcTable, dstTable, "id")

	t.Log("Verifying data in ClickHouse")
	dstRows, err := s.GetRows(dstTable, "id,str_col,int_col,float_col,bool_col")
	require.NoError(t, err, "should fetch rows from ClickHouse")
	require.Len(t, dstRows.Records, len(testData), "should have all rows in destination")

	if len(dstRows.Records) > 0 {
		firstRow := dstRows.Records[0]
		require.Equal(t, int64(1), firstRow[0].Value(), "ID should match")
		require.Equal(t, "test string", firstRow[1].Value(), "string column should match")
		require.Equal(t, int64(42), firstRow[2].Value(), "int column should match")
		require.InDelta(t, 3.14159, firstRow[3].Value().(float64), 0.00001, "float column should match")
		require.Equal(t, true, firstRow[4].Value(), "bool column should match")
		t.Log("Basic type verification passed")
	}

	datetimeRows, err := s.GetRows(dstTable, "id,datetime_col")
	require.NoError(t, err, "should fetch datetime column")
	require.Len(t, datetimeRows.Records, len(testData), "should have all rows for datetime check")
	if len(datetimeRows.Records) > 0 {
		firstRow := datetimeRows.Records[0]
		expectedDatetime := time.Date(2024, 1, 15, 14, 30, 0, 0, time.UTC)
		actualDatetime, ok := firstRow[1].Value().(time.Time)
		require.True(t, ok, "datetime column should be time.Time")
		require.True(t, expectedDatetime.Equal(actualDatetime), "datetime column should match, got %v", actualDatetime)
		t.Log("Datetime type verification passed")
	}

	arrayRows, err := s.GetRows(dstTable, "id,array_str,array_int,array_bool")
	require.NoError(t, err, "should fetch array columns")
	if len(arrayRows.Records) > 0 {
		firstRow := arrayRows.Records[0]
		t.Logf("Array columns: str=%v, int=%v, bool=%v",
			firstRow[1].Value(), firstRow[2].Value(), firstRow[3].Value())
	}

	env.Cancel(ctx)
}

func (s BigQueryClickhouseSuite) Test_Out_Of_Range_Dates() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "test_date_range")
	dstTable := srcTable + "_dst"

	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
	require.NoError(t, table.Create(ctx, &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "date_col", Type: bigquery.DateFieldType, Required: true},
			{Name: "array_date", Type: bigquery.DateFieldType, Repeated: true},
		},
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{Columns: []string{"id"}},
		},
	}))
	defer func() {
		if err := table.Delete(ctx); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	}()

	type TestRow struct {
		ArrayDate []civil.Date `bigquery:"array_date"`
		DateCol   civil.Date   `bigquery:"date_col"`
		ID        int64        `bigquery:"id"`
	}
	minDate := civil.Date{Year: 1, Month: 1, Day: 1}
	maxDate := civil.Date{Year: 9999, Month: 12, Day: 31}
	inRange := civil.Date{Year: 2024, Month: 1, Day: 15}
	require.NoError(t, table.Inserter().Put(ctx, []TestRow{
		{ID: 1, DateCol: maxDate, ArrayDate: []civil.Date{minDate, inRange, maxDate}},
		{ID: 2, DateCol: minDate, ArrayDate: []civil.Date{}},
		{ID: 3, DateCol: inRange, ArrayDate: []civil.Date{inRange}},
	}))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable),
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.EnvWaitForCount(env, s, "out of range dates replicated", dstTable, "id", 3)

	// date_col is Date32: older ClickHouse versions saturate to 1900-01-01..2299-12-31, newer ones store the value
	// as is, so the expected value is what toDate32 yields on the same server. array_date is Array(Date), which
	// saturates to 1970-01-01..2149-06-06 everywhere.
	rows, err := s.GetRows(dstTable, "id,toString(date_col),arrayStringConcat(arrayMap(x -> toString(x), array_date), ','),"+
		"toString(toDate32('0001-01-01')),toString(toDate32('9999-12-31'))")
	require.NoError(t, err)
	require.Len(t, rows.Records, 3)
	chMin := rows.Records[0][3].Value().(string)
	chMax := rows.Records[0][4].Value().(string)
	require.Contains(t, []string{"1900-01-01", "0001-01-01"}, chMin)
	require.Contains(t, []string{"2299-12-31", "9999-12-31"}, chMax)

	actual := make([][]any, 0, len(rows.Records))
	for _, record := range rows.Records {
		actual = append(actual, []any{record[0].Value(), record[1].Value(), record[2].Value()})
	}
	require.Equal(t, [][]any{
		{int64(1), chMax, "1970-01-01,2024-01-15,2149-06-06"},
		{int64(2), chMin, ""},
		{int64(3), "2024-01-15", "2024-01-15"},
	}, actual)

	env.Cancel(ctx)
}

func (s BigQueryClickhouseSuite) Test_JSON_Support() {
	t := s.T()
	ctx := t.Context()

	t.Logf("ClickHouse database: %s", s.Peer().Config.(*protos.Peer_ClickhouseConfig).ClickhouseConfig.Database)

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "test_json")
	dstTable := srcTable + "_dst"

	t.Logf("Creating test table %s with JSON column", srcTable)

	// Define the table schema with JSON column
	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "name", Type: bigquery.StringFieldType, Required: true},
		{Name: "metadata", Type: bigquery.JSONFieldType, Required: false},
		{Name: "tags", Type: bigquery.StringFieldType, Repeated: true},
	}

	// Create the table
	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
	err := table.Create(ctx, &bigquery.TableMetadata{
		Schema: schema,
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{
				Columns: []string{"id"},
			},
		},
	})
	require.NoError(t, err, "should create table successfully")

	// Cleanup: delete table after test
	defer func() {
		if err := table.Delete(ctx); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	}()

	type TestRow struct {
		Name     string
		Metadata bigquery.NullJSON
		Tags     []string
		ID       int64
	}

	testData := []TestRow{
		{
			ID:   1,
			Name: "Product A",
			Metadata: bigquery.NullJSON{JSONVal: `{
				"price": 99.99,
				"in_stock": true,
				"category": "electronics",
				"specs": {"weight": 1.5, "color": "black"},
				"reviewCount": 42
			}`, Valid: true},
			Tags: []string{"featured", "sale"},
		},
		{
			ID:   2,
			Name: "Product B",
			Metadata: bigquery.NullJSON{JSONVal: `{
				"price": 149.50,
				"in_stock": false,
				"category": "furniture",
				"specs": {"dimensions": {"width": 100, "height": 200}}
			}`, Valid: true},
			Tags: []string{"new", "premium"},
		},
		{
			ID:       3,
			Name:     "Product C",
			Metadata: bigquery.NullJSON{},
			Tags:     []string{"clearance"},
		},
	}

	inserter := table.Inserter()
	err = inserter.Put(ctx, testData)
	require.NoError(t, err, "should insert test data successfully")

	time.Sleep(2 * time.Second)

	count, err := source.helper.CountRowsWithDataset(ctx, source.config.DatasetId, srcTable, "")
	require.NoError(t, err, "should be able to count rows")
	require.Equal(t, len(testData), count, "should have inserted all test rows")
	t.Logf("Inserted %d rows into source table", count)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable),
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)

	// Streaming inserts can take seconds to become visible to queries, so keep re-reading the source.
	e2e.EnvWaitForEqualTablesWithNames(env, s, "JSON data replicated", srcTable, dstTable, "id,name")

	t.Log("Verifying JSON data in ClickHouse")
	dstRows, err := s.GetRows(dstTable, "id,name,metadata")
	require.NoError(t, err, "should fetch rows from ClickHouse")
	require.Len(t, dstRows.Records, len(testData), "should have all rows in destination")

	if len(dstRows.Records) > 0 {
		firstRow := dstRows.Records[0]
		require.Equal(t, int64(1), firstRow[0].Value(), "first row ID should be 1")
		require.Equal(t, "Product A", firstRow[1].Value(), "first row name should match")

		jsonStr, ok := firstRow[2].Value().(string)
		require.True(t, ok, "JSON should be stored as string")
		require.Contains(t, jsonStr, "price", "JSON should contain price field")
		require.Contains(t, jsonStr, "99.99", "JSON should contain price value")
		require.Contains(t, jsonStr, "electronics", "JSON should contain category value")
		t.Logf("JSON content verified: %s", jsonStr)
	}

	env.Cancel(ctx)
}

func (s BigQueryClickhouseSuite) Test_GCS_Cleanup_After_Initial_Load() {
	t := s.T()
	ctx := t.Context()

	t.Logf("ClickHouse database: %s", s.Peer().Config.(*protos.Peer_ClickhouseConfig).ClickhouseConfig.Database)

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "test_gcs_cleanup")
	dstTable := srcTable + "_dst"

	t.Logf("Creating test table %s", srcTable)

	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
		{Name: "data", Type: bigquery.StringFieldType, Required: true},
		{Name: "value", Type: bigquery.IntegerFieldType, Required: false},
	}

	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
	err := table.Create(ctx, &bigquery.TableMetadata{
		Schema: schema,
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{
				Columns: []string{"id"},
			},
		},
	})
	require.NoError(t, err, "should create table successfully")

	defer func() {
		if err := table.Delete(ctx); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	}()

	type TestRow struct {
		Data  string `bigquery:"data"`
		ID    int64  `bigquery:"id"`
		Value int64  `bigquery:"value"`
	}

	testData := []TestRow{
		{ID: 1, Data: "test data 1", Value: 100},
		{ID: 2, Data: "test data 2", Value: 200},
		{ID: 3, Data: "test data 3", Value: 300},
		{ID: 4, Data: "test data 4", Value: 400},
		{ID: 5, Data: "test data 5", Value: 500},
	}

	inserter := table.Inserter()
	err = inserter.Put(ctx, testData)
	require.NoError(t, err, "should insert test data successfully")

	time.Sleep(2 * time.Second)

	count, err := source.helper.CountRowsWithDataset(ctx, source.config.DatasetId, srcTable, "")
	require.NoError(t, err, "should be able to count rows")
	require.Equal(t, len(testData), count, "should have inserted all test rows")
	t.Logf("Inserted %d rows into source table", count)

	gcsStagingPath := bigQueryTestStagingPath(s, "test_cleanup/"+srcTable)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable),
				DestinationTableIdentifier: s.DestinationTable(dstTable),
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = true
	flowConnConfig.SnapshotStagingPath = gcsStagingPath

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)

	// Streaming inserts can take seconds to become visible to queries, so keep re-reading the source.
	e2e.EnvWaitForEqualTablesWithNames(env, s, "data replicated", srcTable, dstTable, "id")

	t.Log("Verifying data in ClickHouse")
	dstRows, err := s.GetRows(dstTable, "id,data,value")
	require.NoError(t, err, "should fetch rows from ClickHouse")
	require.Len(t, dstRows.Records, len(testData), "should have all rows in destination")

	env.Cancel(ctx)

	t.Log("Checking GCS staging path for exported objects")

	e2e.EnvWaitFor(t, env, time.Second*30, fmt.Sprintf("GCS path %s to be cleaned up", gcsStagingPath), func() bool {
		objectCount, err := source.helper.CountObjectsInGCSPath(ctx, gcsStagingPath)
		require.NoError(t, err, "should be able to count GCS objects")
		return objectCount > 0
	})
}

func (s *bigQuerySource) GeneratePeer(t *testing.T) *protos.Peer {
	t.Helper()
	peer := &protos.Peer{
		Name: "bigquery_source",
		Type: protos.DBType_BIGQUERY,
		Config: &protos.Peer_BigqueryConfig{
			BigqueryConfig: s.config,
		},
	}
	e2e.CreatePeer(t, peer)
	return peer
}

func (s *bigQuerySource) Teardown(t *testing.T, ctx context.Context, suffix string) {
	t.Helper()
}

func (s *bigQuerySource) Connector() connectors.Connector {
	return s.conn
}

func (s *bigQuerySource) Exec(ctx context.Context, sql string, args ...any) error {
	if len(args) != 0 {
		return fmt.Errorf("bigQuerySource.Exec: positional query args are not supported (got %d), format them into sql instead", len(args))
	}

	it, err := s.client.Query(sql).Read(ctx)
	if err != nil {
		return err
	}
	var row []bigquery.Value
	for {
		if err := it.Next(&row); err != nil {
			if errors.Is(err, iterator.Done) {
				return nil
			}
			return err
		}
	}
}

func (s *bigQuerySource) GetRows(ctx context.Context, suffix string, table string, cols string) (*model.QRecordBatch, error) {
	dataset := s.config.DatasetId
	if table == tripsTable {
		dataset = permanentDataset
	}
	query := fmt.Sprintf("SELECT %s FROM `%s.%s.%s`", cols, s.config.ProjectId, dataset, table)

	orderByColumns := strings.TrimSpace(strings.Split(cols, ",")[0])
	if orderByColumns != "" {
		query += " ORDER BY " + orderByColumns
	}

	return s.helper.ExecuteAndProcessQuery(ctx, query)
}
