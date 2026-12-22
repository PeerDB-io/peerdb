//go:build tilt

package bigquery_clickhouse

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/bigquery/storage/managedwriter/adapt"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	connmetadata "github.com/PeerDB-io/peerdb/flow/connectors/external_metadata"
	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

type bqCdcRow struct {
	Val string
	ID  int64
}

type bqCdcIngestionRow struct {
	ID        int64
	Val       string
	UpdatedAt time.Time
}

type bqCdcStorageWriter struct {
	client      *managedwriter.Client
	messageDesc protoreflect.MessageDescriptor
	tableParent string
}

func newBqCdcStorageWriter(
	ctx context.Context,
	source *bigQuerySource,
	table *bigquery.Table,
) (*bqCdcStorageWriter, error) {
	ServiceAccountJSON, err := json.Marshal(source.helper.ServiceAccount) //nolint:gosec // test credential used in memory
	if err != nil {
		return nil, fmt.Errorf("marshal BigQuery test service account: %w", err)
	}
	client, err := managedwriter.NewClient(ctx, source.config.ProjectId,
		option.WithAuthCredentialsJSON(option.ServiceAccount, ServiceAccountJSON))
	if err != nil {
		return nil, fmt.Errorf("create Storage Write API client: %w", err)
	}

	metadata, err := table.Metadata(ctx)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("read table metadata: %w", err)
	}
	storageSchema, err := adapt.BQSchemaToStorageTableSchema(metadata.Schema)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("convert table schema for Storage Write API: %w", err)
	}
	descriptor, err := adapt.StorageSchemaToProto2Descriptor(storageSchema, "root")
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("build Storage Write API descriptor: %w", err)
	}
	messageDesc, ok := descriptor.(protoreflect.MessageDescriptor)
	if !ok {
		client.Close()
		return nil, fmt.Errorf("Storage Write API schema did not produce a message descriptor")
	}

	return &bqCdcStorageWriter{
		client:      client,
		messageDesc: messageDesc,
		tableParent: managedwriter.TableParentFromParts(table.ProjectID, table.DatasetID, table.TableID),
	}, nil
}

func (w *bqCdcStorageWriter) Close() error {
	return w.client.Close()
}

func (w *bqCdcStorageWriter) Append(
	ctx context.Context,
	row bqCdcIngestionRow,
	streamType managedwriter.StreamType,
) error {
	descriptorProto, err := adapt.NormalizeDescriptor(w.messageDesc)
	if err != nil {
		return fmt.Errorf("normalize Storage Write API descriptor: %w", err)
	}
	stream, err := w.client.NewManagedStream(ctx,
		managedwriter.WithDestinationTable(w.tableParent),
		managedwriter.WithType(streamType),
		managedwriter.WithSchemaDescriptor(descriptorProto),
	)
	if err != nil {
		return fmt.Errorf("create %s stream: %w", streamType, err)
	}
	defer stream.Close()

	message := dynamicpb.NewMessage(w.messageDesc)
	fields := w.messageDesc.Fields()
	message.Set(fields.ByName("id"), protoreflect.ValueOfInt64(row.ID))
	message.Set(fields.ByName("val"), protoreflect.ValueOfString(row.Val))
	message.Set(fields.ByName("updated_at"), protoreflect.ValueOfInt64(row.UpdatedAt.UnixMicro()))
	wireRow, err := proto.Marshal(message)
	if err != nil {
		return fmt.Errorf("marshal Storage Write API row: %w", err)
	}

	var appendOptions []managedwriter.AppendOption
	if streamType != managedwriter.DefaultStream {
		appendOptions = append(appendOptions, managedwriter.WithOffset(0))
	}
	result, err := stream.AppendRows(ctx, [][]byte{wireRow}, appendOptions...)
	if err != nil {
		return fmt.Errorf("append Storage Write API row: %w", err)
	}
	if _, err := result.GetResult(ctx); err != nil {
		return fmt.Errorf("wait for Storage Write API append: %w", err)
	}

	switch streamType {
	case managedwriter.DefaultStream:
		return nil
	case managedwriter.BufferedStream:
		// FlushRows takes the inclusive, zero-based offset of the last row to
		// expose. This append contains one row at offset 0.
		if _, err := stream.FlushRows(ctx, 0); err != nil {
			return fmt.Errorf("flush buffered stream: %w", err)
		}
		if _, err := stream.Finalize(ctx); err != nil {
			return fmt.Errorf("finalize buffered stream: %w", err)
		}
		return nil
	case managedwriter.PendingStream:
		if _, err := stream.Finalize(ctx); err != nil {
			return fmt.Errorf("finalize pending stream: %w", err)
		}
		response, err := w.client.BatchCommitWriteStreams(ctx, &storagepb.BatchCommitWriteStreamsRequest{
			Parent:       managedwriter.TableParentFromStreamName(stream.StreamName()),
			WriteStreams: []string{stream.StreamName()},
		})
		if err != nil {
			return fmt.Errorf("commit pending stream: %w", err)
		}
		if len(response.StreamErrors) != 0 {
			return fmt.Errorf("commit pending stream returned errors: %v", response.StreamErrors)
		}
		return nil
	default:
		if _, err := stream.Finalize(ctx); err != nil {
			return fmt.Errorf("finalize %s stream: %w", streamType, err)
		}
		return nil
	}
}

func bqInsertAllRow(
	ctx context.Context,
	table *bigquery.Table,
	row bqCdcIngestionRow,
) error {
	return table.Inserter().Put(ctx, &bigquery.ValuesSaver{
		Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "val", Type: bigquery.StringFieldType},
			{Name: "updated_at", Type: bigquery.TimestampFieldType, Required: true},
		},
		InsertID: fmt.Sprintf("bq-cdc-ingestion-%d", row.ID),
		Row:      []bigquery.Value{row.ID, row.Val, row.UpdatedAt},
	})
}

func bqLoadRow(
	ctx context.Context,
	table *bigquery.Table,
	row bqCdcIngestionRow,
) error {
	var contents bytes.Buffer
	if err := json.NewEncoder(&contents).Encode(struct {
		ID        int64  `json:"id"`
		Val       string `json:"val"`
		UpdatedAt string `json:"updated_at"`
	}{
		ID:        row.ID,
		Val:       row.Val,
		UpdatedAt: row.UpdatedAt.Format(time.RFC3339Nano),
	}); err != nil {
		return fmt.Errorf("encode load row: %w", err)
	}

	source := bigquery.NewReaderSource(&contents)
	source.SourceFormat = bigquery.JSON
	loader := table.LoaderFrom(source)
	loader.WriteDisposition = bigquery.WriteAppend
	job, err := loader.Run(ctx)
	if err != nil {
		return fmt.Errorf("start load job: %w", err)
	}
	status, err := job.Wait(ctx)
	if err != nil {
		return fmt.Errorf("wait for load job: %w", err)
	}
	if err := status.Err(); err != nil {
		return fmt.Errorf("load job failed: %w", err)
	}
	return nil
}

func createBigQueryCdcSourceTable(
	ctx context.Context, t *testing.T, source *bigQuerySource, tableName string, enableChangeHistory bool,
) string {
	t.Helper()

	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(tableName)
	err := table.Create(ctx, &bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType, Required: true},
			{Name: "val", Type: bigquery.StringFieldType, Required: false},
			{Name: "updated_at", Type: bigquery.TimestampFieldType, Required: true, DefaultValueExpression: "CURRENT_TIMESTAMP"},
		},
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{Columns: []string{"id"}},
		},
	})
	require.NoError(t, err, "should create BigQuery CDC source table %s", tableName)

	t.Cleanup(func() {
		if err := table.Delete(context.Background()); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", tableName, err)
		}
	})

	fqn := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, tableName)
	if enableChangeHistory {
		require.NoError(t, source.Exec(ctx, fmt.Sprintf("ALTER TABLE `%s` SET OPTIONS(enable_change_history=true)", fqn)),
			"should enable enable_change_history on %s", tableName)
	}
	return fqn
}

func bqInsertRows(ctx context.Context, t *testing.T, source *bigQuerySource, tableFQN string, rows []bqCdcRow) {
	t.Helper()
	if len(rows) == 0 {
		return
	}

	values := make([]string, len(rows))
	for i, row := range rows {
		values[i] = fmt.Sprintf("(%d, %s)", row.ID, bqQuoteStringLiteral(row.Val))
	}
	sql := fmt.Sprintf("INSERT INTO `%s` (id, val) VALUES %s", tableFQN, strings.Join(values, ", "))
	require.NoError(t, source.Exec(ctx, sql), "should insert rows into %s", tableFQN)
}

func bqUpdateRowVal(ctx context.Context, t *testing.T, source *bigQuerySource, tableFQN string, id int64, newVal string) {
	t.Helper()
	sql := fmt.Sprintf("UPDATE `%s` SET val = %s WHERE id = %d", tableFQN, bqQuoteStringLiteral(newVal), id)
	require.NoError(t, source.Exec(ctx, sql), "should update row %d in %s", id, tableFQN)
}

func bqDeleteRow(ctx context.Context, t *testing.T, source *bigQuerySource, tableFQN string, id int64) {
	t.Helper()
	sql := fmt.Sprintf("DELETE FROM `%s` WHERE id = %d", tableFQN, id)
	require.NoError(t, source.Exec(ctx, sql), "should delete row %d from %s", id, tableFQN)
}

func bqQuoteStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "\\'") + "'"
}

func createBigQueryAllTypesCdcSourceTable(
	ctx context.Context, t *testing.T, source *bigQuerySource, tableName string,
) string {
	t.Helper()
	fqn := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, tableName)
	err := source.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (
		id INT64 NOT NULL,
		str_col STRING,
		bytes_col BYTES,
		int_col INT64,
		float_col FLOAT64,
		bool_col BOOL,
		ts_col TIMESTAMP,
		date_col DATE,
		time_col TIME,
		datetime_col DATETIME,
		numeric_col NUMERIC,
		bignumeric_col BIGNUMERIC,
		geography_col GEOGRAPHY,
		json_col JSON,
		interval_col INTERVAL,
		range_date_col RANGE<DATE>,
		record_col STRUCT<nested_str STRING, nested_int INT64>,
		array_str ARRAY<STRING>,
		array_bytes ARRAY<BYTES>,
		array_int ARRAY<INT64>,
		array_float ARRAY<FLOAT64>,
		array_bool ARRAY<BOOL>,
		array_ts ARRAY<TIMESTAMP>,
		array_date ARRAY<DATE>,
		array_datetime ARRAY<DATETIME>,
		array_time ARRAY<TIME>,
		array_numeric ARRAY<NUMERIC>,
		array_bignumeric ARRAY<BIGNUMERIC>,
		array_geography ARRAY<GEOGRAPHY>,
		array_json ARRAY<JSON>,
		array_interval ARRAY<INTERVAL>,
		array_range ARRAY<RANGE<DATE>>,
		array_record ARRAY<STRUCT<item_name STRING, item_count INT64>>,
		numeric_param_col NUMERIC(10, 2),
		bignumeric_param_col BIGNUMERIC(40, 20),
		PRIMARY KEY(id) NOT ENFORCED
	)`, quoteBigQueryTableFQN(fqn)))
	require.NoError(t, err, "should create all-types BigQuery CDC source table %s", tableName)

	t.Cleanup(func() {
		table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(tableName)
		if err := table.Delete(context.Background()); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", tableName, err)
		}
	})
	return fqn
}

func quoteBigQueryTableFQN(fqn string) string {
	return "`" + strings.ReplaceAll(fqn, "`", "\\`") + "`"
}

type bqCdcFlowParams struct {
	eventsFunction    protos.BigqueryCdcEventsFunction
	replicationMethod protos.BigQueryReplicationMethod
	watermarkColumn   string
}

func bqCdcFlowConnectionConfig(
	s BigQueryClickhouseSuite, srcTable, dstTable string, params bqCdcFlowParams,
) *protos.FlowConnectionConfigs {
	source := s.Source().(*bigQuerySource)
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTable),
		TableMappings: []*protos.TableMapping{
			{
				SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable),
				DestinationTableIdentifier: s.DestinationTable(dstTable),
				BigqueryCdcEventsFunction:  params.eventsFunction,
				QueryCdcWatermarkColumn:    params.watermarkColumn,
			},
		},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.InitialSnapshotOnly = false
	configureBigQueryCdcFlow(flowConnConfig, params.replicationMethod)
	return flowConnConfig
}

func configureBigQueryCdcFlow(flowConnConfig *protos.FlowConnectionConfigs, replicationMethod protos.BigQueryReplicationMethod) {
	flowConnConfig.SnapshotStagingPath = fmt.Sprintf("%s/%s", stagingTestBucket, flowConnConfig.FlowJobName)
	flowConnConfig.SourceConnectorConfig = &protos.FlowConnectionConfigs_BigqueryCdcConfig{
		BigqueryCdcConfig: &protos.BigqueryCdcConfig{
			ReplicationMethod: replicationMethod,
		},
	}
	flowConnConfig.IdleTimeoutSeconds = 5
	flowConnConfig.Env = map[string]string{
		"PEERDB_QUERY_CDC_SAFETY_LAG_SECONDS": "5",
	}
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Snapshot_To_CDC_Handoff() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_handoff")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	// present before the mirror exists - must land via the initial snapshot.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "pre-snapshot-1"}, {ID: 2, Val: "pre-snapshot-2"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// inserted strictly after T - must arrive via CDC polling, not the snapshot.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 3, Val: "post-snapshot-1"}})

	e2e.EnvWaitFor(t, env, 4*time.Minute, "post-snapshot insert picked up by CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 3
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Appends_Insert_Only covers APPENDS mode
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Appends_Insert_Only() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_appends")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "initial-1"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// first CDC wave.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 2, Val: "wave-1-a"}, {ID: 3, Val: "wave-1-b"}})
	e2e.EnvWaitFor(t, env, 4*time.Minute, "first CDC wave picked up", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 3
	})

	// second CDC wave, on a later poll cycle.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 4, Val: "wave-2-a"}})
	e2e.EnvWaitFor(t, env, 4*time.Minute, "second CDC wave picked up", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 4
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	// This MERGE updates id=1, deletes id=3, and inserts id=5. APPENDS should
	// replicate only id=5, leaving its previously captured versions of ids 1
	// and 3 unchanged.
	mergeSQL := fmt.Sprintf(`MERGE INTO %s AS target
		USING (
			SELECT 1 AS id, 'merge-updated' AS val, 'update' AS action
			UNION ALL SELECT 3, 'unused', 'delete'
			UNION ALL SELECT 5, 'merge-inserted', 'insert'
		) AS incoming
		ON target.id = incoming.id
		WHEN MATCHED AND incoming.action = 'delete' THEN DELETE
		WHEN MATCHED THEN UPDATE SET val = incoming.val, updated_at = CURRENT_TIMESTAMP()
		WHEN NOT MATCHED THEN INSERT (id, val, updated_at) VALUES (incoming.id, incoming.val, CURRENT_TIMESTAMP())`,
		quoteBigQueryTableFQN(tableFQN))
	require.NoError(t, source.Exec(ctx, mergeSQL), "should execute MERGE against APPENDS source")

	var valByID map[int64]string
	e2e.EnvWaitFor(t, env, 4*time.Minute, "MERGE insert branch picked up by APPENDS CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		valByID = make(map[int64]string, len(rows.Records))
		for _, rec := range rows.Records {
			valByID[rec[0].Value().(int64)] = rec[1].Value().(string)
		}
		return len(valByID) == 5 && valByID[5] == "merge-inserted"
	})
	require.Equal(t, "initial-1", valByID[1], "APPENDS must ignore MERGE's matched UPDATE branch")
	require.Equal(t, "wave-1-b", valByID[3], "APPENDS must ignore MERGE's matched DELETE branch")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Query_Mode covers BIGQUERY_REPLICATION_METHOD_QUERY: a plain
// SELECT ... WHERE watermark_column > lower AND watermark_column <= upper scan,
// rather than APPENDS()/CHANGES(). The initial snapshot is bounded by the
// watermark column's max value at setup time instead of FOR SYSTEM_TIME AS OF.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Query_Mode() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_query_mode")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	// present before the mirror exists - must land via the initial snapshot.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "pre-snapshot-1"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY,
		watermarkColumn:   "updated_at",
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// inserted strictly after the snapshot's watermark bound - must arrive via the
	// watermark-column CDC poll, not the snapshot.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 2, Val: "post-snapshot-1"}, {ID: 3, Val: "post-snapshot-2"}})

	e2e.EnvWaitFor(t, env, 4*time.Minute, "post-snapshot insert picked up via watermark-column query", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 3
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	// Query mode can replicate updates only when the update also advances the
	// configured watermark. The destination upserts the newer version by PK.
	updateSQL := fmt.Sprintf("UPDATE %s SET val = 'query-updated', updated_at = CURRENT_TIMESTAMP() WHERE id = 2",
		quoteBigQueryTableFQN(tableFQN))
	require.NoError(t, source.Exec(ctx, updateSQL), "should update query-mode row and advance its watermark")
	e2e.EnvWaitFor(t, env, 4*time.Minute, "watermark-advancing update picked up by query CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		for _, rec := range rows.Records {
			if rec[0].Value().(int64) == 2 {
				return rec[1].Value().(string) == "query-updated"
			}
		}
		return false
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Query_Mode_Multi_File_Batch verifies that one logical CDC
// poll can be staged as multiple Avro files and normalized one file at a time.
// The rows are inserted in one BigQuery statement, matching daily ingestion
// jobs where many rows share the same watermark timestamp.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Query_Mode_Multi_File_Batch() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_query_multi_file")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "pre-snapshot"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY,
		watermarkColumn:   "updated_at",
	})
	// Every CDC row exceeds this limit, so the batch splits regardless of row order.
	flowConnConfig.Env["PEERDB_S3_BYTES_PER_AVRO_FILE"] = "4096"
	flowConnConfig.Env["PEERDB_S3_UUID_PREFIX"] = "false"

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// Use one explicit watermark for every row to emulate a daily ingestion job
	// that makes a large batch visible at a single watermark timestamp.
	watermark := time.Now().UTC().Format("2006-01-02 15:04:05.999999")
	largeValueA := strings.Repeat("a", 16*1024)
	largeValueB := strings.Repeat("b", 16*1024)
	largeValueC := strings.Repeat("c", 16*1024)
	require.NoError(t, source.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, val, updated_at) VALUES
			(2, '%s', TIMESTAMP '%s'),
			(3, '%s', TIMESTAMP '%s'),
			(4, '%s', TIMESTAMP '%s')`,
		quoteBigQueryTableFQN(tableFQN), largeValueA, watermark, largeValueB, watermark, largeValueC, watermark)))

	e2e.EnvWaitFor(t, env, 4*time.Minute, "multi-file CDC batch normalized", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 4
	})
	destinationRows, err := s.GetRows(dstTable, "id,val")
	require.NoError(t, err)
	valByID := make(map[int64]string, len(destinationRows.Records))
	for _, row := range destinationRows.Records {
		valByID[row[0].Value().(int64)] = row[1].Value().(string)
	}
	require.Equal(t, map[int64]string{
		1: "pre-snapshot",
		2: largeValueA,
		3: largeValueB,
		4: largeValueC,
	}, valByID)

	// Staged S3 objects are retained after normalization.
	s3Helper := s.GenericSuite.(e2e.ClickHouseSuite).S3Helper()
	stagedObjects, err := s3Helper.ListAllFiles(ctx, flowConnConfig.FlowJobName)
	require.NoError(t, err)
	cdcFilePrefix := dstTable + "_1."
	cdcFileKeys := make([]string, 0, len(stagedObjects))
	for _, object := range stagedObjects {
		if object.Key != nil && strings.Contains(*object.Key, cdcFilePrefix) {
			cdcFileKeys = append(cdcFileKeys, *object.Key)
		}
	}
	require.GreaterOrEqual(t, len(cdcFileKeys), 2,
		"one logical CDC batch should be split into multiple staged Avro files; staged objects: %v", cdcFileKeys)
	for chunk := range cdcFileKeys {
		require.Condition(t, func() bool {
			expectedSuffix := fmt.Sprintf("%s%06d.avro", cdcFilePrefix, chunk)
			return slices.ContainsFunc(cdcFileKeys, func(key string) bool {
				return strings.HasSuffix(key, expectedSuffix)
			})
		}, "one logical CDC batch should contain data chunk %d; staged objects: %v", chunk, cdcFileKeys)
	}

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Ingestion_Methods runs three mirrors over the same source
// table and verifies that each supported BigQuery append path is visible to
// QUERY, APPENDS, and CHANGES replication.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Ingestion_Methods() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_ingest")
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, true)
	table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)

	// Query-mode setup takes MAX(updated_at) as its initial cursor. Seed the
	// table so all three mirrors have the same non-empty snapshot boundary.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "snapshot-seed"}})

	type runningPipe struct {
		name     string
		dstTable string
		env      e2e.WorkflowRun
	}
	pipeSpecs := []struct {
		name   string
		params bqCdcFlowParams
	}{
		{
			name: "query",
			params: bqCdcFlowParams{
				eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
				replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY,
				watermarkColumn:   "updated_at",
			},
		},
		{
			name: "appends",
			params: bqCdcFlowParams{
				eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
				replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
			},
		},
		{
			name: "changes",
			params: bqCdcFlowParams{
				eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES,
				replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
			},
		},
	}

	temporalClient := e2e.NewTemporalClient(t)
	var pipes []runningPipe
	t.Cleanup(func() {
		for _, pipe := range pipes {
			if !pipe.env.Finished(context.Background()) {
				pipe.env.Cancel(context.Background())
			}
		}
	})
	for _, spec := range pipeSpecs {
		dstTable := srcTable + "_" + spec.name + "_dst"
		flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, spec.params)
		flowConnConfig.FlowJobName = e2e.AddSuffix(s, "cdc_ingest_"+spec.name)
		flowConnConfig.SnapshotStagingPath = bigQueryTestStagingPath(s, srcTable+"_"+spec.name)

		env := e2e.ExecutePeerflow(t, temporalClient, flowConnConfig)
		e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
		pipes = append(pipes, runningPipe{name: spec.name, dstTable: dstTable, env: env})
	}

	for _, pipe := range pipes {
		e2e.EnvWaitForEqualTablesWithNamesStaticSource(pipe.env, s,
			pipe.name+" initial snapshot landed", srcTable, pipe.dstTable, "id,val")
	}

	storageWriter, err := newBqCdcStorageWriter(ctx, source, table)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, storageWriter.Close())
	})

	ingestionMethods := []struct {
		name  string
		write func(context.Context, bqCdcIngestionRow) error
	}{
		{
			name: "dml-insert",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return source.Exec(ctx, fmt.Sprintf(
					"INSERT INTO `%s` (id, val, updated_at) VALUES (%d, %s, TIMESTAMP(%s))",
					tableFQN, row.ID, bqQuoteStringLiteral(row.Val),
					bqQuoteStringLiteral(row.UpdatedAt.Format(time.RFC3339Nano))))
			},
		},
		{
			name: "insertall",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return bqInsertAllRow(ctx, table, row)
			},
		},
		{
			name: "load-job",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return bqLoadRow(ctx, table, row)
			},
		},
		{
			name: "storage-default",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return storageWriter.Append(ctx, row, managedwriter.DefaultStream)
			},
		},
		{
			name: "storage-committed",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return storageWriter.Append(ctx, row, managedwriter.CommittedStream)
			},
		},
		{
			name: "storage-buffered",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return storageWriter.Append(ctx, row, managedwriter.BufferedStream)
			},
		},
		{
			name: "storage-pending",
			write: func(ctx context.Context, row bqCdcIngestionRow) error {
				return storageWriter.Append(ctx, row, managedwriter.PendingStream)
			},
		},
	}

	for i, ingestion := range ingestionMethods {
		passed := t.Run(ingestion.name, func(t *testing.T) {
			row := bqCdcIngestionRow{
				ID:        int64(i + 2),
				Val:       ingestion.name,
				UpdatedAt: time.Now().UTC().Truncate(time.Microsecond),
			}
			require.NoError(t, ingestion.write(ctx, row))

			expectedRows := i + 2 // snapshot seed plus every completed ingestion case.
			for _, pipe := range pipes {
				e2e.EnvWaitForCount(pipe.env, s,
					fmt.Sprintf("%s row reached %s mirror", ingestion.name, pipe.name),
					pipe.dstTable, "id,val", expectedRows)
				e2e.RequireEqualTablesWithNames(s, srcTable, pipe.dstTable, "id,val")
			}
		})
		if !passed {
			break
		}
	}

	for _, pipe := range pipes {
		pipe.env.Cancel(ctx)
		e2e.RequireEnvCanceled(t, pipe.env)
	}
}

// Test_BigQuery_CDC_Query_Missing_Watermark_Column exercises the
// MISSING_WATERMARK_COLUMN classification through the full Query CDC pull and
// user-facing flow-error path.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Query_Missing_Watermark_Column() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_q_drop_wm")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "pre-snapshot"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY,
		watermarkColumn:   "updated_at",
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// Ensure at least one Query CDC poll has succeeded, so the connector has
	// initialized its per-table source-column cache before the watermark disappears.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 2, Val: "before-watermark-drop"}})
	e2e.EnvWaitForCount(env, s, "query CDC initialized", dstTable, "id,val", 2)

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	require.NoError(t, err)
	require.NoError(t, source.Exec(ctx, fmt.Sprintf("ALTER TABLE %s DROP COLUMN updated_at",
		quoteBigQueryTableFQN(tableFQN))), "should drop the Query CDC watermark column")

	e2e.EnvWaitFor(t, env, 4*time.Minute, "missing watermark column reported to user", func() bool {
		count, err := e2e.GetLogCount(ctx, catalogPool, flowConnConfig.FlowJobName, "error",
			`watermark column "updated_at" no longer exists on source table`)
		if err != nil {
			t.Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	})
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t),
		"a failed table poll should remain in the per-table retry loop")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Source_Column_Dropped_Mid_CDC covers a table mapping whose
// cached schema still has a column the customer later drops from the source
// table.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Source_Column_Dropped_Mid_CDC() {
	for _, scenario := range []struct {
		name            string
		tableSuffix     string // kept short: gets baked into BigQuery table/flow names, which feed into a
		nullableEnabled bool   // Temporal child-workflow ID that has a 255-char limit (QRep clone workflow).
		dropColumn      string
		wantNull        bool
	}{
		{
			name: "nullable_column_with_nullable_enabled_lands_as_null", tableSuffix: "null_true",
			nullableEnabled: true, dropColumn: "val", wantNull: true,
		},
		{
			name: "nullable_column_without_nullable_enabled_lands_as_zero_value", tableSuffix: "null_false",
			nullableEnabled: false, dropColumn: "val", wantNull: false,
		},
		{
			name: "non_nullable_column_lands_as_zero_value_regardless", tableSuffix: "req_note",
			nullableEnabled: false, dropColumn: "required_note", wantNull: false,
		},
	} {
		s.T().Run(scenario.name, func(t *testing.T) {
			ctx := t.Context()

			source := s.Source().(*bigQuerySource)
			srcTable := e2e.AddSuffix(s, "cdc_coldrop_"+scenario.tableSuffix)
			dstTable := srcTable + "_dst"
			tableFQN := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, srcTable)

			require.NoError(t, source.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (
				id INT64 NOT NULL,
				val STRING,
				required_note STRING NOT NULL,
				PRIMARY KEY(id) NOT ENFORCED
			)`, quoteBigQueryTableFQN(tableFQN))), "should create BigQuery CDC source table %s", srcTable)
			t.Cleanup(func() {
				table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
				if err := table.Delete(context.Background()); err != nil {
					t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
				}
			})

			// present before the mirror exists - must land via the initial snapshot,
			// with the table mapping's schema capturing all three columns.
			require.NoError(t, source.Exec(ctx, fmt.Sprintf(
				"INSERT INTO %s (id, val, required_note) VALUES (1, %s, %s)",
				quoteBigQueryTableFQN(tableFQN), bqQuoteStringLiteral("initial-1"), bqQuoteStringLiteral("note-1"))),
				"should insert the initial row")

			flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
				eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
				replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
			})
			if scenario.nullableEnabled {
				flowConnConfig.Env["PEERDB_NULLABLE"] = "true"
			}

			tc := e2e.NewTemporalClient(t)
			env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
			e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

			e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val,required_note")

			require.NoError(t, source.Exec(ctx, fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s",
				quoteBigQueryTableFQN(tableFQN), scenario.dropColumn)),
				"should drop %s from the source table", scenario.dropColumn)

			remainingCol := "val"
			if scenario.dropColumn == "val" {
				remainingCol = "required_note"
			}
			require.NoError(t, source.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, %s) VALUES (2, %s)",
				quoteBigQueryTableFQN(tableFQN), remainingCol, bqQuoteStringLiteral("row-2"))),
				"should insert a row without %s after it was dropped", scenario.dropColumn)

			e2e.EnvWaitFor(t, env, 4*time.Minute, "row inserted after the column drop is picked up by CDC", func() bool {
				rows, err := s.GetRows(dstTable, "id")
				if err != nil {
					t.Log(err)
					return false
				}
				return len(rows.Records) == 2
			})

			rows, err := s.GetRows(dstTable, "id,"+scenario.dropColumn)
			require.NoError(t, err)
			var found bool
			var landedIsNull bool
			for _, rec := range rows.Records {
				if rec[0].Value().(int64) == 2 {
					found = true
					landedIsNull = rec[1].Value() == nil
				}
			}
			require.True(t, found, "row inserted after %s was dropped should not be lost or block replication", scenario.dropColumn)
			require.Equal(t, scenario.wantNull, landedIsNull,
				"row inserted after %s was dropped should land with the expected NULL-ness", scenario.dropColumn)

			require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t),
				"dropping a mapped column must not affect the mirror's running state")

			env.Cancel(ctx)
			e2e.RequireEnvCanceled(t, env)
		})
	}
}

// Test_BigQuery_CDC_All_Types inserts its row only after replication setup, so
// every value must travel through APPENDS(), qvalueFromBigQueryValue, and the CDC
// destination path. This complements Test_Types, which exercises snapshot export.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_All_Types() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_all_types")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryAllTypesCdcSourceTable(ctx, t, source, srcTable)

	flowConnConfig := bqCdcFlowConnectionConfig(
		s, srcTable, dstTable, bqCdcFlowParams{
			eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
			replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
		},
	)
	flowConnConfig.DoInitialSnapshot = false

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	e2e.EnvWaitFor(t, env, 2*time.Minute, "CDC-only mirror is running", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	err := source.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (
		1,
		'text value',
		b'hi',
		-42,
		3.5,
		TRUE,
		TIMESTAMP '2024-01-02 03:04:05.123456+00',
		DATE '2024-01-02',
		TIME '03:04:05.123456',
		DATETIME '2024-01-02 03:04:05.123456',
		NUMERIC '123.456789123',
		BIGNUMERIC '0.12345678901234567890123456789012345678',
		ST_GEOGFROMTEXT('POINT(1 2)'),
		JSON '{"n":18446744073709551615}',
		INTERVAL '1-2 3 4:5:6' YEAR TO SECOND,
		RANGE<DATE> '[2024-01-01, 2024-02-01)',
		STRUCT('nested', 7),
		['a', 'b'],
		[b'hi', b'bye'],
		[1, 2],
		[1.5, 2.5],
		[TRUE, FALSE],
		[TIMESTAMP '2024-01-02 03:04:05+00'],
		[DATE '2024-01-02'],
		[DATETIME '2024-01-02 03:04:05.123456'],
		[TIME '03:04:05.123456'],
		[NUMERIC '1.123456789'],
		[BIGNUMERIC '0.12345678901234567890123456789012345678'],
		[ST_GEOGFROMTEXT('POINT(1 2)')],
		[JSON '{"x":1}', JSON '[true]'],
		[INTERVAL 2 DAY],
		[RANGE<DATE> '[2024-01-01, 2024-02-01)'],
		[STRUCT('item', 9)],
		NUMERIC '12345678.91',
		BIGNUMERIC '12345678901234567890.12345678901234567891'
	)`, quoteBigQueryTableFQN(tableFQN)))
	require.NoError(t, err, "should insert all-types CDC row")

	e2e.EnvWaitFor(t, env, 4*time.Minute, "all-types row picked up by CDC", func() bool {
		rows, err := s.GetRows(dstTable, "id")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 1
	})

	rows, err := s.GetRows(dstTable,
		"bignumeric_col,interval_col,range_date_col,record_col,array_bytes,array_time,array_json,array_record,"+
			"numeric_col,numeric_param_col,bignumeric_param_col")
	require.NoError(t, err)
	require.Len(t, rows.Records, 1)
	row := rows.Records[0]

	bigNumeric, ok := row[0].Value().(decimal.Decimal)
	require.True(t, ok, "BIGNUMERIC should land as decimal.Decimal")
	require.Equal(t, "0.12345678901234567890123456789012345678", bigNumeric.String())
	require.Equal(t, "1-2 3 4:5:6", row[1].Value())
	require.Equal(t, "[2024-01-01, 2024-02-01)", row[2].Value())
	require.Equal(t, `{"nested_str":"nested","nested_int":7}`, row[3].Value()) //nolint:testifylint // exact match: JSONEq ignores key order
	require.Equal(t, []string{"aGk=", "Ynll"}, row[4].Value())
	arrayTime, ok := row[5].Value().([]time.Time)
	require.True(t, ok, "array_time should land as an array of time-of-day values, got %T", row[5].Value())
	require.Len(t, arrayTime, 1)
	require.Equal(t, "03:04:05.123456", arrayTime[0].UTC().Format("15:04:05.000000"))
	require.JSONEq(t, `[{"x":1},[true]]`, row[6].Value().(string))
	arrayRecord, ok := row[7].Value().([]string)
	require.True(t, ok)
	require.Len(t, arrayRecord, 1)
	require.Equal(t, `{"item_name":"item","item_count":9}`, arrayRecord[0]) //nolint:testifylint // exact match: JSONEq ignores key order
	// the staged Avro decimal must carry each column's precision/scale, or ClickHouse rejects the insert
	// into the narrower Decimal(P, S) destination column
	for i, expected := range []string{"123.456789123", "12345678.91", "12345678901234567890.12345678901234567891"} {
		num, ok := row[8+i].Value().(decimal.Decimal)
		require.True(t, ok, "numeric column %d should land as decimal.Decimal, got %T", 8+i, row[8+i].Value())
		require.Equal(t, expected, num.String())
	}

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Snapshot_And_CDC_Struct_JSON_Match checks that STRUCT columns
// land identically whether a row arrives via the initial snapshot (Parquet export)
// or via CDC (Go JSON encoding), with keys in schema order.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Snapshot_And_CDC_Struct_JSON_Match() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_struct_match")
	dstTable := srcTable + "_dst"
	tableFQN := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, srcTable)
	// Field names are deliberately not in alphabetical order.
	require.NoError(t, source.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (
		id INT64 NOT NULL,
		record_col STRUCT<nested_str STRING, nested_int INT64, sub STRUCT<z STRING, y INT64>>,
		array_record ARRAY<STRUCT<item_name STRING, item_count INT64>>,
		float_record STRUCT<nan_val FLOAT64, pos_inf FLOAT64, neg_inf FLOAT64, finite FLOAT64>,
		event_params ARRAY<STRUCT<key STRING, value STRUCT<double_value FLOAT64>>>,
		typed_record STRUCT<i INT64, wide INT64, f FLOAT64, wide_f FLOAT64, n NUMERIC, n_int NUMERIC, bn BIGNUMERIC,
			s STRING, b BYTES, d DATE, dt DATETIME, t TIME, ts TIMESTAMP, g GEOGRAPHY, j JSON, iv INTERVAL,
			ints ARRAY<INT64>, empty ARRAY<STRING>>,
		PRIMARY KEY(id) NOT ENFORCED
	)`, quoteBigQueryTableFQN(tableFQN))), "should create struct BigQuery CDC source table %s", srcTable)
	t.Cleanup(func() {
		table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
		if err := table.Delete(context.Background()); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	})

	insertRow := func(id int64) {
		t.Helper()
		require.NoError(t, source.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (
			%d,
			STRUCT('nested', 7, STRUCT('zz', 1)),
			[STRUCT('item', 9), STRUCT('other', 3)],
			STRUCT(CAST('NaN' AS FLOAT64), CAST('inf' AS FLOAT64), CAST('-inf' AS FLOAT64), 1.5),
			[STRUCT('k1', STRUCT(CAST('NaN' AS FLOAT64))), STRUCT('k2', STRUCT(2.25))],
			STRUCT(7, 9007199254740993, 0.1, 1e20, NUMERIC '1.5', NUMERIC '42', BIGNUMERIC '0.12345678901234567890123456789012345678',
				'a<b>&c', b'hi', DATE '2024-01-02', DATETIME '2024-01-02 03:04:05.1', TIME '03:04:05.123456',
				TIMESTAMP '2024-01-02 03:04:05.1234+00', ST_GEOGFROMTEXT('POINT(1 2)'), JSON '{"b":1,"a":"x<y"}',
				INTERVAL '1-2 -3 4:5:6.5' YEAR TO SECOND, [1, 2], ARRAY<STRING>[])
		)`, quoteBigQueryTableFQN(tableFQN), id)), "should insert struct row %d", id)
	}

	// present before the mirror exists - lands via the initial snapshot.
	insertRow(1)

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	waitForRows := func(reason string, n int) {
		t.Helper()
		e2e.EnvWaitFor(t, env, 4*time.Minute, reason, func() bool {
			rows, err := s.GetRows(dstTable, "id")
			if err != nil {
				t.Log(err)
				return false
			}
			return len(rows.Records) == n
		})
	}
	waitForRows("snapshot row landed", 1)

	// inserted after the snapshot - lands via CDC.
	insertRow(2)
	waitForRows("CDC row landed", 2)

	rows, err := s.GetRows(dstTable, "id,record_col,array_record,float_record,event_params,typed_record")
	require.NoError(t, err)
	require.Len(t, rows.Records, 2)
	snapshotRow, cdcRow := rows.Records[0], rows.Records[1]
	require.Equal(t, int64(1), snapshotRow[0].Value())
	require.Equal(t, int64(2), cdcRow[0].Value())

	expectedRecord := `{"nested_str":"nested","nested_int":7,"sub":{"z":"zz","y":1}}`
	expectedArray := []string{`{"item_name":"item","item_count":9}`, `{"item_name":"other","item_count":3}`}
	expectedFloatRecord := `{"nan_val":"NaN","pos_inf":"Infinity","neg_inf":"-Infinity","finite":1.5}`
	expectedEventParams := []string{`{"key":"k1","value":{"double_value":"NaN"}}`, `{"key":"k2","value":{"double_value":2.25}}`}
	require.Equal(t, expectedRecord, cdcRow[1].Value(), "CDC record_col")
	require.Equal(t, expectedArray, cdcRow[2].Value(), "CDC array_record")
	require.Equal(t, expectedFloatRecord, cdcRow[3].Value(), "CDC float_record")
	require.Equal(t, expectedEventParams, cdcRow[4].Value(), "CDC event_params")
	require.NotEmpty(t, cdcRow[5].Value(), "CDC typed_record")
	for i, col := range []string{"record_col", "array_record", "float_record", "event_params", "typed_record"} {
		require.Equal(t, cdcRow[i+1].Value(), snapshotRow[i+1].Value(), "snapshot and CDC %s should match", col)
	}

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// bqSnapshotCDCMatchColumns has a scalar and an array column for every BigQuery type, each with
// a regular value and an edge value. TestBigQueryTypesCoveredBySnapshotCDCMatch fails until a
// type added to bqTypeKinds gets columns here.
var bqSnapshotCDCMatchColumns = []struct {
	name, ddl, value, edge string
}{
	{"str_col", "STRING", "'text'", `'ü "q"\n😀'`},
	{"bytes_col", "BYTES", "b'hi'", `b'\x00\xff'`},
	{"int_col", "INT64", "-42", "-9223372036854775808"},
	{"float_col", "FLOAT64", "3.5", "1.7976931348623157e308"},
	{"bool_col", "BOOL", "TRUE", "FALSE"},
	{"ts_col", "TIMESTAMP", "TIMESTAMP '2024-01-02 03:04:05.123456+00'", "TIMESTAMP '0001-01-01 12:34:56.123456+00'"},
	{"date_col", "DATE", "DATE '2024-01-02'", "DATE '9999-12-31'"},
	{"time_col", "TIME", "TIME '03:04:05.123456'", "TIME '23:59:59.999999'"},
	{"datetime_col", "DATETIME", "DATETIME '2024-01-02 03:04:05.123456'", "DATETIME '9999-12-31 23:59:59.999999'"},
	{"numeric_col", "NUMERIC", "NUMERIC '123.456789123'", "NUMERIC '-99999999999999999999999999999.999999999'"},
	{
		"bignumeric_col", "BIGNUMERIC", "BIGNUMERIC '0.12345678901234567890123456789012345678'",
		"BIGNUMERIC '-12345678901234567890123456789012345678.12345678901234567890123456789012345678'",
	},
	{"geography_col", "GEOGRAPHY", "ST_GEOGPOINT(1, 2)", "ST_GEOGFROMTEXT('LINESTRING(0 0, 1 1)')"},
	{"json_col", "JSON", `JSON '{"b":1,"a":"x"}'`, `JSON '{"a":[1,"ü"],"n":null}'`},
	{"interval_col", "INTERVAL", "INTERVAL '1-2 3 4:5:6.5' YEAR TO SECOND", "INTERVAL '-1-2 -3 -4:5:6.5' YEAR TO SECOND"},
	{"range_date", "RANGE<DATE>", "RANGE<DATE> '[2024-01-01, UNBOUNDED)'", "RANGE<DATE> '[UNBOUNDED, UNBOUNDED)'"},
	{
		"range_datetime", "RANGE<DATETIME>", "RANGE<DATETIME> '[2024-01-02 03:04:05.1, 2024-01-02 03:04:06)'",
		"RANGE<DATETIME> '[0001-01-01 00:00:00, UNBOUNDED)'",
	},
	{"range_ts", "RANGE<TIMESTAMP>", "RANGE<TIMESTAMP> '[2024-01-02 03:04:05.1+00, UNBOUNDED)'", "RANGE<TIMESTAMP> '[UNBOUNDED, UNBOUNDED)'"},
	{"record_col", "STRUCT<a STRING, n INT64>", "STRUCT('x', 1)", "STRUCT(CAST(NULL AS STRING), -1)"},
	{"array_str", "ARRAY<STRING>", "['a', 'b']", "['', 'ü']"},
	{"array_bytes", "ARRAY<BYTES>", "[b'hi', b'bye']", `[b'\x00\xff']`},
	{"array_int", "ARRAY<INT64>", "[1, 2]", "[-9223372036854775808]"},
	{"array_float", "ARRAY<FLOAT64>", "[1.5, 2.5]", "[1.7976931348623157e308]"},
	{"array_bool", "ARRAY<BOOL>", "[TRUE, FALSE]", "[FALSE]"},
	{
		"array_ts", "ARRAY<TIMESTAMP>", "[TIMESTAMP '2024-01-02 03:04:05+00']",
		"[TIMESTAMP '0001-01-01 12:34:56.123456+00', TIMESTAMP '9999-12-31 23:59:59.999999+00']",
	},
	{"array_date", "ARRAY<DATE>", "[DATE '2024-01-02']", "[DATE '0001-01-01', DATE '9999-12-31']"},
	{
		"array_datetime", "ARRAY<DATETIME>", "[DATETIME '2024-01-02 03:04:05.123456', DATETIME '2024-01-03 00:00:00']",
		"[DATETIME '0001-01-01 12:34:56']",
	},
	{"array_time", "ARRAY<TIME>", "[TIME '03:04:05.123456']", "[TIME '23:59:59.999999']"},
	{"array_numeric", "ARRAY<NUMERIC>", "[NUMERIC '1.123456789']", "[NUMERIC '-99999999999999999999999999999.999999999']"},
	{
		"array_bignumeric", "ARRAY<BIGNUMERIC>", "[BIGNUMERIC '0.12345678901234567890123456789012345678']",
		"[BIGNUMERIC '-12345678901234567890123456789012345678.12345678901234567890123456789012345678']",
	},
	{"array_geography", "ARRAY<GEOGRAPHY>", "[ST_GEOGPOINT(1, 2), ST_GEOGFROMTEXT('LINESTRING(0 0, 1 1)')]", "[ST_GEOGPOINT(-180, -90)]"},
	{"array_json", "ARRAY<JSON>", `[JSON '{"x":1}', JSON '[true]']`, `[JSON 'null', JSON '"ü"']`},
	{"array_interval", "ARRAY<INTERVAL>", "[INTERVAL 2 DAY, INTERVAL '1:2:3.25' HOUR TO SECOND]", "[INTERVAL -1 DAY]"},
	{
		"array_range", "ARRAY<RANGE<TIMESTAMP>>",
		"[RANGE<TIMESTAMP> '[UNBOUNDED, 2024-01-02 03:04:05+00)', RANGE<TIMESTAMP> '[2024-01-02 03:04:05.123456+00, UNBOUNDED)']",
		"[RANGE<TIMESTAMP> '[UNBOUNDED, UNBOUNDED)']",
	},
	{"array_record", "ARRAY<STRUCT<a STRING>>", "[STRUCT('y'), STRUCT('z')]", "[STRUCT(CAST(NULL AS STRING))]"},
}

// Test_BigQuery_CDC_Snapshot_And_CDC_Types_Match checks that every BigQuery type lands the same
// whether a row arrives through the snapshot's Parquet export or through CDC. The two paths load
// into ClickHouse differently, so the binary formats that change that loading are each covered.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Snapshot_And_CDC_Types_Match() {
	for _, binaryFormat := range []string{"raw", "hex"} {
		s.T().Run(binaryFormat, func(t *testing.T) {
			s.testBigQuerySnapshotAndCDCTypesMatch(t, binaryFormat)
		})
	}
}

func (s BigQueryClickhouseSuite) testBigQuerySnapshotAndCDCTypesMatch(t *testing.T, binaryFormat string) {
	t.Helper()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_types_match_"+binaryFormat)
	dstTable := srcTable + "_dst"
	tableFQN := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, srcTable)

	columns := make([]string, 0, len(bqSnapshotCDCMatchColumns))
	columnDDL := make([]string, 0, len(bqSnapshotCDCMatchColumns))
	values := make([]string, 0, len(bqSnapshotCDCMatchColumns))
	edges := make([]string, 0, len(bqSnapshotCDCMatchColumns))
	nulls := make([]string, 0, len(bqSnapshotCDCMatchColumns))
	for _, col := range bqSnapshotCDCMatchColumns {
		columns = append(columns, col.name)
		columnDDL = append(columnDDL, col.name+" "+col.ddl)
		values = append(values, col.value)
		edges = append(edges, col.edge)
		if strings.HasPrefix(col.ddl, "ARRAY<") {
			nulls = append(nulls, "[]")
		} else {
			nulls = append(nulls, "NULL")
		}
	}
	require.NoError(t, source.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id INT64 NOT NULL, %s, PRIMARY KEY(id) NOT ENFORCED)",
		quoteBigQueryTableFQN(tableFQN), strings.Join(columnDDL, ", "))), "should create BigQuery CDC source table %s", srcTable)
	t.Cleanup(func() {
		table := source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
		if err := table.Delete(context.Background()); err != nil {
			t.Logf("Warning: failed to delete test table %s: %v", srcTable, err)
		}
	})

	// inserts a row of values, one of edge values and one of NULLs, with ids from firstID
	insertRows := func(firstID int64) {
		t.Helper()
		require.NoError(t, source.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (%d, %s), (%d, %s), (%d, %s)",
			quoteBigQueryTableFQN(tableFQN),
			firstID, strings.Join(values, ", "),
			firstID+1, strings.Join(edges, ", "),
			firstID+2, strings.Join(nulls, ", "))), "should insert rows from %d", firstID)
	}

	// present before the mirror exists - land via the initial snapshot.
	insertRows(1)

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	flowConnConfig.Env["PEERDB_CLICKHOUSE_BINARY_FORMAT"] = binaryFormat

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	waitForRows := func(reason string, n int) {
		t.Helper()
		e2e.EnvWaitFor(t, env, 4*time.Minute, reason, func() bool {
			rows, err := s.GetRows(dstTable, "id")
			if err != nil {
				t.Log(err)
				return false
			}
			return len(rows.Records) == n
		})
	}
	waitForRows("snapshot rows landed", 3)

	// inserted after the snapshot - land via CDC.
	insertRows(4)
	waitForRows("CDC rows landed", 6)

	rows, err := s.GetRows(dstTable, "id,"+strings.Join(columns, ","))
	require.NoError(t, err)
	require.Len(t, rows.Records, 6)
	for i, record := range rows.Records {
		require.Equal(t, int64(i+1), record[0].Value())
	}
	value := func(id int, col string) any {
		return rows.Records[id-1][slices.Index(columns, col)+1].Value()
	}

	// equal rows prove nothing if both paths dropped the values
	for _, col := range columns {
		require.NotEmpty(t, value(4, col), "CDC %s", col)
	}
	// both paths clamp to ClickHouse's 1900-2299 range, keeping the time of day
	require.Equal(t, time.Date(1900, 1, 1, 12, 34, 56, 123456000, time.UTC), value(5, "ts_col").(time.Time).UTC())
	require.Equal(t, time.Date(2299, 12, 31, 0, 0, 0, 0, time.UTC), value(5, "date_col").(time.Time).UTC())
	if binaryFormat == "hex" {
		require.Equal(t, "00FF", value(5, "bytes_col"))
	} else {
		require.Equal(t, "\x00\xff", value(5, "bytes_col"))
	}
	// Both paths share one projection, so comparing them can't catch a projection that
	// turns NULL into TO_JSON_STRING's 'null'.
	for _, id := range []int{3, 6} {
		for _, col := range []string{"json_col", "record_col"} {
			require.Empty(t, value(id, col), "row %d %s", id, col)
		}
	}

	for snapshotID := 1; snapshotID <= 3; snapshotID++ {
		for _, col := range columns {
			require.Equal(t, value(snapshotID+3, col), value(snapshotID, col),
				"snapshot row %d and CDC row %d should match for %s", snapshotID, snapshotID+3, col)
		}
	}

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Changes_Insert_Update_Delete covers CHANGES mode across
// individual DML, every MERGE branch, and whole-table replacement/removal.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Changes_Insert_Update_Delete() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_changes")
	dstTable := srcTable + "_dst"
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, true)

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{
		{ID: 1, Val: "initial-1"},
		{ID: 2, Val: "initial-2"},
		{ID: 3, Val: "initial-3"},
	})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	flowConnConfig.Env = map[string]string{"PEERDB_QUERY_CDC_SAFETY_LAG_SECONDS": "5"}

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// insert.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 4, Val: "inserted"}})
	// update
	bqUpdateRowVal(ctx, t, source, tableFQN, 1, "updated")
	// delete.
	bqDeleteRow(ctx, t, source, tableFQN, 2)

	// post-change expected set: {1: updated, 3: initial-3, 4: inserted} - id=2 deleted.
	var valByID map[int64]string
	e2e.EnvWaitFor(t, env, 4*time.Minute, "insert/update/delete picked up by CHANGES CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		valByID = make(map[int64]string, len(rows.Records))
		for _, rec := range rows.Records {
			valByID[rec[0].Value().(int64)] = rec[1].Value().(string)
		}
		return valByID[1] == "updated" && valByID[3] == "initial-3" && valByID[4] == "inserted" && len(valByID) == 3
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	require.Equal(t, "updated", valByID[1], "update should have replaced the row's val, not appeared alongside the old value")
	require.NotContains(t, valByID, int64(2), "deleted row should not be present in the destination")
	require.Equal(t, "inserted", valByID[4])

	apiClient, err := e2e.NewApiClient()
	require.NoError(t, err)
	e2e.EnvWaitFor(t, env, 2*time.Minute, "CDC table counts include insert, update, and delete", func() bool {
		counts, err := apiClient.CDCTableTotalCounts(ctx, &protos.CDCTableTotalCountsRequest{
			FlowJobName: flowConnConfig.FlowJobName,
		})
		if err != nil {
			t.Log(err)
			return false
		}
		if len(counts.TablesData) != 1 || counts.TablesData[0].TableName != flowConnConfig.TableMappings[0].DestinationTableIdentifier {
			return false
		}
		tableCounts := counts.TablesData[0].Counts
		return tableCounts.InsertsCount == 1 && tableCounts.UpdatesCount == 1 && tableCounts.DeletesCount == 1 &&
			tableCounts.TotalCount == 3 && counts.TotalData.InsertsCount == 1 &&
			counts.TotalData.UpdatesCount == 1 && counts.TotalData.DeletesCount == 1 && counts.TotalData.TotalCount == 3
	})

	// Exercise all three MERGE outcomes in one transaction: update the matched
	// id=1 row, delete the matched id=3 row, and insert the unmatched id=5 row.
	mergeSQL := fmt.Sprintf(`MERGE INTO %s AS target
		USING (
			SELECT 1 AS id, 'merge-updated' AS val, 'update' AS action
			UNION ALL SELECT 3, 'unused', 'delete'
			UNION ALL SELECT 5, 'merge-inserted', 'insert'
		) AS incoming
		ON target.id = incoming.id
		WHEN MATCHED AND incoming.action = 'delete' THEN DELETE
		WHEN MATCHED THEN UPDATE SET val = incoming.val, updated_at = CURRENT_TIMESTAMP()
		WHEN NOT MATCHED THEN INSERT (id, val, updated_at) VALUES (incoming.id, incoming.val, CURRENT_TIMESTAMP())`,
		quoteBigQueryTableFQN(tableFQN))
	require.NoError(t, source.Exec(ctx, mergeSQL), "should execute MERGE against CHANGES source")
	e2e.EnvWaitFor(t, env, 4*time.Minute, "all MERGE branches picked up by CHANGES CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		valByID = make(map[int64]string, len(rows.Records))
		for _, rec := range rows.Records {
			valByID[rec[0].Value().(int64)] = rec[1].Value().(string)
		}
		return len(valByID) == 3 && valByID[1] == "merge-updated" && valByID[4] == "inserted" &&
			valByID[5] == "merge-inserted"
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	query := source.client.Query("SELECT 10 AS id, 'write-truncate' AS val, CURRENT_TIMESTAMP() AS updated_at")
	query.Dst = source.client.DatasetInProject(source.config.ProjectId, source.config.DatasetId).Table(srcTable)
	query.WriteDisposition = bigquery.WriteTruncate
	job, err := query.Run(ctx)
	require.NoError(t, err, "should start WRITE_TRUNCATE query job")
	status, err := job.Wait(ctx)
	require.NoError(t, err, "should wait for WRITE_TRUNCATE query job")
	require.NoError(t, status.Err(), "WRITE_TRUNCATE query job should succeed")
	e2e.EnvWaitFor(t, env, 4*time.Minute, "WRITE_TRUNCATE picked up by CHANGES CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 1 && rows.Records[0][0].Value().(int64) == 10 &&
			rows.Records[0][1].Value().(string) == "write-truncate"
	})
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	require.NoError(t, source.Exec(ctx, "TRUNCATE TABLE "+quoteBigQueryTableFQN(tableFQN)),
		"should truncate CHANGES source table")
	e2e.EnvWaitFor(t, env, 4*time.Minute, "TRUNCATE TABLE picked up by CHANGES CDC poll", func() bool {
		rows, err := s.GetRows(dstTable, "id")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 0
	})

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Restart_Mid_Window_Resume covers resuming from the
// persisted per-table cursor (query_cdc_replication_state, written by
// RecordQueryCDCSync in the query-based CDC path) rather than
// re-scanning already-synced rows or dropping rows written while the mirror
// wasn't polling.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Restart_Mid_Window_Resume() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_restart_resume")
	dstTable := srcTable + "_dst"
	sourceTableIdentifier := fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable)
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "initial-1"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	// batch A: synced and checkpointed before the pause.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 2, Val: "batch-a"}})
	e2e.EnvWaitFor(t, env, 4*time.Minute, "batch A picked up before pause", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 2
	})

	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)
	checkpointBeforePause := readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, sourceTableIdentifier)
	require.False(t, checkpointBeforePause.IsZero(), "checkpoint should be persisted after batch A lands")

	e2e.SignalWorkflow(ctx, env, model.FlowSignal, model.PauseSignal)
	e2e.EnvWaitFor(t, env, 1*time.Minute, "paused workflow", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})

	checkpointAtPause := readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, sourceTableIdentifier)

	// batch B: written while the mirror isn't polling - must not be lost.
	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 3, Val: "batch-b"}})

	// checkpoint must not move while paused - nothing is being scanned.
	require.Equal(t, checkpointAtPause, readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, sourceTableIdentifier),
		"checkpoint should stay put while the mirror is paused")

	// CDCDynamicPropertiesSignal auto-unpauses regardless of whether it
	// carries any actual property changes (see addCdcPropertiesSignalListener
	// in workflows/cdc_flow.go) - same resume mechanism
	// Test_Mongo_Can_Resume_After_Delete_Table uses.
	e2e.SignalWorkflow(ctx, env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{})
	e2e.EnvWaitFor(t, env, 1*time.Minute, "resumed workflow", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	e2e.EnvWaitFor(t, env, 4*time.Minute, "batch B picked up after resume", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 3
	})
	// exact-once delivery: if the resumed pull had re-scanned from scratch or
	// duplicated batch A, this full-table comparison against the source would
	// catch it; if batch B had been dropped, the row count check above would
	// already have timed out.
	e2e.RequireEqualTablesWithNames(s, srcTable, dstTable, "id,val")

	require.True(t, readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, sourceTableIdentifier).After(checkpointAtPause),
		"checkpoint should have advanced past batch B after resuming")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Isolated_Table_Failure_Does_Not_Block_Sibling drops one
// source table mid-CDC to force queryCDCPullSyncLoop's poll-failure path
// (flow/activities/flowable_query_cdc.go) and proves a sibling table keeps
// replicating unaffected.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Isolated_Table_Failure_Does_Not_Block_Sibling() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	failedSrc := e2e.AddSuffix(s, "cdc_isolation_failed")
	healthySrc := e2e.AddSuffix(s, "cdc_isolation_healthy")
	failedDst := failedSrc + "_dst"
	healthyDst := healthySrc + "_dst"
	failedFQN := createBigQueryCdcSourceTable(ctx, t, source, failedSrc, false)
	healthyFQN := createBigQueryCdcSourceTable(ctx, t, source, healthySrc, false)
	failedSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, failedSrc)

	bqInsertRows(ctx, t, source, failedFQN, []bqCdcRow{{ID: 1, Val: "failed-initial"}})
	bqInsertRows(ctx, t, source, healthyFQN, []bqCdcRow{{ID: 1, Val: "healthy-initial"}})

	appends := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
	flowConnConfig := bqCdcFlowConnectionConfig(s, failedSrc, failedDst, bqCdcFlowParams{
		eventsFunction:    appends,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	flowConnConfig.TableMappings = append(flowConnConfig.TableMappings, &protos.TableMapping{
		SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, healthySrc),
		DestinationTableIdentifier: s.DestinationTable(healthyDst),
		BigqueryCdcEventsFunction:  appends,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "failed table initial snapshot landed", failedSrc, failedDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "healthy table initial snapshot landed", healthySrc, healthyDst, "id,val")

	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)
	stateBeforeDrop, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, failedSourceID)
	require.NoError(t, err)

	require.NoError(t, source.Exec(ctx, "DROP TABLE "+quoteBigQueryTableFQN(failedFQN)),
		"should drop the failing source table")

	e2e.EnvWaitFor(t, env, 2*time.Minute, "failed table keeps retrying its poll after its source table is dropped", func() bool {
		state, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, failedSourceID)
		if err != nil {
			t.Log(err)
			return false
		}
		return state.LastAttemptAt.After(stateBeforeDrop.LastAttemptAt)
	})

	// healthy sibling keeps advancing while the failed table just retries.
	bqInsertRows(ctx, t, source, healthyFQN, []bqCdcRow{{ID: 2, Val: "healthy-after-sibling-failure"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "healthy row synced despite failed sibling", healthySrc, healthyDst, "id,val")

	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	stateAfterRetries, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, failedSourceID)
	require.NoError(t, err)
	require.Equal(t, stateBeforeDrop.SyncedBatchID, stateAfterRetries.SyncedBatchID,
		"failed table must not advance its synced batch id")

	errorCount, err := e2e.GetLogCount(ctx, shared.CatalogPool{Pool: pool}, flowConnConfig.FlowJobName, "error",
		failedSourceID+"; replication for other tables will continue")
	require.NoError(t, err)
	require.Equal(t, 1, errorCount,
		"the customer-visible error should be emitted once for the table failure episode")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Isolated_Table_Backpressure_Does_Not_Block_Sibling renames
// away one table's ClickHouse destination so its own NormalizeQueryCDC always
// fails, then proves that table's own sync loop backpressures at
// normBufferSize (flow/activities/flowable_query_cdc.go) without slowing
// down a healthy sibling table at all.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Isolated_Table_Backpressure_Does_Not_Block_Sibling() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	stuckSrc := e2e.AddSuffix(s, "cdc_backpressure_stuck")
	healthySrc := e2e.AddSuffix(s, "cdc_backpressure_healthy")
	stuckDst := stuckSrc + "_dst"
	healthyDst := healthySrc + "_dst"
	stuckFQN := createBigQueryCdcSourceTable(ctx, t, source, stuckSrc, false)
	healthyFQN := createBigQueryCdcSourceTable(ctx, t, source, healthySrc, false)
	stuckSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, stuckSrc)

	bqInsertRows(ctx, t, source, stuckFQN, []bqCdcRow{{ID: 1, Val: "stuck-initial"}})
	bqInsertRows(ctx, t, source, healthyFQN, []bqCdcRow{{ID: 1, Val: "healthy-initial"}})

	appends := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
	flowConnConfig := bqCdcFlowConnectionConfig(s, stuckSrc, stuckDst, bqCdcFlowParams{
		eventsFunction:    appends,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	flowConnConfig.TableMappings = append(flowConnConfig.TableMappings, &protos.TableMapping{
		SourceTableIdentifier:      fmt.Sprintf("%s.%s", source.config.DatasetId, healthySrc),
		DestinationTableIdentifier: s.DestinationTable(healthyDst),
		BigqueryCdcEventsFunction:  appends,
	})
	// normBufferSize = max(normBufferHours*3600/idleTimeout, 2), so this floors
	// the backpressure threshold at 2 synced-but-unnormalized batches.
	flowConnConfig.Env["PEERDB_NORMALIZE_BUFFER_HOURS"] = "0"

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "stuck table initial snapshot landed", stuckSrc, stuckDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "healthy table initial snapshot landed", healthySrc, healthyDst, "id,val")

	ch, err := connclickhouse.Connect(ctx, nil, s.Peer().GetClickhouseConfig())
	require.NoError(t, err)
	t.Cleanup(func() { ch.Close() })
	brokenDst := stuckDst + "_renamed_away"
	require.NoError(t, ch.Exec(ctx, fmt.Sprintf("RENAME TABLE `%s` TO `%s`", stuckDst, brokenDst)),
		"should rename the stuck table's destination to force normalize failures")

	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)

	bqInsertRows(ctx, t, source, stuckFQN, []bqCdcRow{{ID: 2, Val: "wave-1"}})
	e2e.EnvWaitFor(t, env, 2*time.Minute, "stuck table stages its first CDC batch", func() bool {
		state, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, stuckSourceID)
		if err != nil {
			t.Log(err)
			return false
		}
		return state.SyncedBatchID >= 1
	})

	bqInsertRows(ctx, t, source, stuckFQN, []bqCdcRow{{ID: 3, Val: "wave-2"}})
	e2e.EnvWaitFor(t, env, 2*time.Minute, "stuck table's own backpressure caps its sync/normalize gap at 2", func() bool {
		state, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, stuckSourceID)
		if err != nil {
			t.Log(err)
			return false
		}
		return state.SyncedBatchID == 2 && state.NormalizedBatchID == 0
	})

	// a third wave must not get synced while backpressured - the cap must hold.
	bqInsertRows(ctx, t, source, stuckFQN, []bqCdcRow{{ID: 4, Val: "wave-3"}})
	require.Never(t, func() bool {
		state, err := fetchQueryCDCReplicationState(ctx, pool, flowConnConfig.FlowJobName, stuckSourceID)
		return err == nil && state.SyncedBatchID > 2
	}, 15*time.Second, time.Second,
		"backpressured table must not sync past its own normalize buffer while normalize keeps failing")

	// healthy sibling is unaffected by the stuck table's backpressure.
	bqInsertRows(ctx, t, source, healthyFQN, []bqCdcRow{{ID: 2, Val: "healthy-wave-1"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "healthy row synced despite stuck sibling", healthySrc, healthyDst, "id,val")
	bqInsertRows(ctx, t, source, healthyFQN, []bqCdcRow{{ID: 3, Val: "healthy-wave-2"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "second healthy row synced despite stuck sibling", healthySrc, healthyDst, "id,val")

	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	errorCount, err := e2e.GetLogCount(ctx, shared.CatalogPool{Pool: pool}, flowConnConfig.FlowJobName, "error",
		stuckSourceID+"; replication for other tables will continue")
	require.NoError(t, err)
	require.Equal(t, 1, errorCount,
		"the customer-visible normalize-failure error should be emitted once for the backpressure episode")

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Isolated_Table_Removal_Mid_CDC runs CDC on two tables,
// pauses the mirror, removes one table from the mirror config
// and checks that: the removed table's per-table state is pruned, it stops receiving updates, the retained
// table is unaffected, and the table replication state API keeps working correctly.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Isolated_Table_Removal_Mid_CDC() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	retainedSrc := e2e.AddSuffix(s, "cdc_isolated_remove_retained")
	removedSrc := e2e.AddSuffix(s, "cdc_isolated_remove_removed")
	retainedDst := retainedSrc + "_dst"
	removedDst := removedSrc + "_dst"
	retainedFQN := createBigQueryCdcSourceTable(ctx, t, source, retainedSrc, false)
	removedFQN := createBigQueryCdcSourceTable(ctx, t, source, removedSrc, false)
	retainedSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, retainedSrc)
	removedSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, removedSrc)

	bqInsertRows(ctx, t, source, retainedFQN, []bqCdcRow{{ID: 1, Val: "retained-initial"}})
	bqInsertRows(ctx, t, source, removedFQN, []bqCdcRow{{ID: 1, Val: "removed-initial"}})

	appends := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
	flowConnConfig := bqCdcFlowConnectionConfig(s, retainedSrc, retainedDst, bqCdcFlowParams{
		eventsFunction:    appends,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	removedMapping := &protos.TableMapping{
		SourceTableIdentifier:      removedSourceID,
		DestinationTableIdentifier: s.DestinationTable(removedDst),
		BigqueryCdcEventsFunction:  appends,
	}
	flowConnConfig.TableMappings = append(flowConnConfig.TableMappings, removedMapping)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "retained table initial snapshot landed", retainedSrc, retainedDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "removed table initial snapshot landed", removedSrc, removedDst, "id,val")

	// cdc for a while: both tables get a wave of changes before the removal.
	bqInsertRows(ctx, t, source, retainedFQN, []bqCdcRow{{ID: 2, Val: "retained-cdc-1"}})
	bqInsertRows(ctx, t, source, removedFQN, []bqCdcRow{{ID: 2, Val: "removed-cdc-1"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "retained table CDC wave landed", retainedSrc, retainedDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "removed table CDC wave landed", removedSrc, removedDst, "id,val")

	apiClient, err := e2e.NewApiClient()
	require.NoError(t, err)
	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)

	stateBeforeRemoval, err := apiClient.GetQueryCDCReplicationState(ctx, &protos.GetQueryCDCReplicationStateRequest{
		FlowJobName: flowConnConfig.FlowJobName,
	})
	require.NoError(t, err)
	var maxBatchIDBeforeRemoval int64
	for _, table := range stateBeforeRemoval.Tables {
		if table.SourceTableIdentifier == retainedSourceID {
			maxBatchIDBeforeRemoval = table.SyncedBatchId
			break
		}
	}
	require.Positive(t, maxBatchIDBeforeRemoval, "retained table should have a synced CDC batch recorded before removal")

	e2e.SignalWorkflow(ctx, env, model.FlowSignal, model.PauseSignal)
	e2e.EnvWaitFor(t, env, 1*time.Minute, "paused workflow", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})

	// CDCDynamicPropertiesSignal auto-unpauses regardless of payload
	e2e.SignalWorkflow(ctx, env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{
		RemovedTables: []*protos.TableMapping{removedMapping},
	})
	e2e.EnvWaitFor(t, env, 1*time.Minute, "resumed workflow after table removal", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	e2e.EnvWaitFor(t, env, 2*time.Minute, "removed table's replication state is pruned", func() bool {
		exists, err := queryCDCReplicationStateExists(ctx, pool, flowConnConfig.FlowJobName, removedSourceID)
		if err != nil {
			t.Log(err)
			return false
		}
		return !exists
	})

	// retained table keeps replicating after the removal.
	bqInsertRows(ctx, t, source, retainedFQN, []bqCdcRow{{ID: 3, Val: "retained-cdc-2"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "retained table CDC continues after removal", retainedSrc, retainedDst, "id,val")

	// removed table's source keeps changing, but the mirror must no longer pick it up.
	bqInsertRows(ctx, t, source, removedFQN, []bqCdcRow{{ID: 3, Val: "removed-after-removal"}})
	require.Never(t, func() bool {
		rows, err := s.GetRows(removedDst, "id,val")
		return err == nil && len(rows.Records) > 2
	}, 20*time.Second, 2*time.Second,
		"removed table must stop receiving CDC updates once dropped from the mirror")

	// GetQueryCDCReplicationState keeps working after a table removal - the
	// retained table's continued sync still shows up.
	e2e.EnvWaitFor(t, env, 2*time.Minute,
		"table replication state handler reports new batches from the retained table after removal", func() bool {
			response, err := apiClient.GetQueryCDCReplicationState(ctx, &protos.GetQueryCDCReplicationStateRequest{
				FlowJobName: flowConnConfig.FlowJobName,
			})
			if err != nil {
				t.Log(err)
				return false
			}
			for _, table := range response.Tables {
				if table.SourceTableIdentifier == retainedSourceID {
					return table.SyncedBatchId > maxBatchIDBeforeRemoval && table.LastSyncedAt != nil
				}
			}
			return false
		})

	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Table_Addition_Mid_CDC verifies that an added table gets
// both its initial snapshot and a cursor from which query-based CDC can resume.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Table_Addition_Mid_CDC() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	existingSrc := e2e.AddSuffix(s, "cdc_addition_existing")
	addedSrc := e2e.AddSuffix(s, "cdc_addition_added")
	existingDst := existingSrc + "_dst"
	addedDst := addedSrc + "_dst"
	existingFQN := createBigQueryCdcSourceTable(ctx, t, source, existingSrc, false)
	addedFQN := createBigQueryCdcSourceTable(ctx, t, source, addedSrc, false)
	addedSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, addedSrc)

	bqInsertRows(ctx, t, source, existingFQN, []bqCdcRow{{ID: 1, Val: "existing-initial"}})
	bqInsertRows(ctx, t, source, addedFQN, []bqCdcRow{{ID: 1, Val: "added-pre-snapshot"}})

	appends := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
	flowConnConfig := bqCdcFlowConnectionConfig(s, existingSrc, existingDst, bqCdcFlowParams{
		eventsFunction:    appends,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "existing table initial snapshot landed", existingSrc, existingDst, "id,val")

	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)
	e2e.SignalWorkflow(ctx, env, model.FlowSignal, model.PauseSignal)
	e2e.EnvWaitFor(t, env, time.Minute, "paused workflow", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})

	e2e.SignalWorkflow(ctx, env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{
		AdditionalTables: []*protos.TableMapping{{
			SourceTableIdentifier:      addedSourceID,
			DestinationTableIdentifier: s.DestinationTable(addedDst),
			BigqueryCdcEventsFunction:  appends,
		}},
	})
	e2e.EnvWaitFor(t, env, 5*time.Minute, "resumed workflow after table addition", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "added table initial snapshot landed", addedSrc, addedDst, "id,val")
	checkpointAfterAddition := readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, addedSourceID)
	require.False(t, checkpointAfterAddition.IsZero())

	bqInsertRows(ctx, t, source, addedFQN, []bqCdcRow{{ID: 2, Val: "added-cdc-1"}})
	bqInsertRows(ctx, t, source, existingFQN, []bqCdcRow{{ID: 2, Val: "existing-cdc-1"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "added table CDC wave landed", addedSrc, addedDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "existing table CDC continues after addition", existingSrc, existingDst, "id,val")
	require.True(t, readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, addedSourceID).After(checkpointAfterAddition))
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

// Test_BigQuery_CDC_Table_Addition_Skip_Initial_Snapshot verifies that a table added
// without an initial load still gets a CDC cursor, so its changes are replicated.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Table_Addition_Skip_Initial_Snapshot() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	existingSrc := e2e.AddSuffix(s, "cdc_addition_noload_existing")
	addedSrc := e2e.AddSuffix(s, "cdc_addition_noload_added")
	existingDst := existingSrc + "_dst"
	addedDst := addedSrc + "_dst"
	existingFQN := createBigQueryCdcSourceTable(ctx, t, source, existingSrc, false)
	addedFQN := createBigQueryCdcSourceTable(ctx, t, source, addedSrc, false)
	addedSourceID := fmt.Sprintf("%s.%s", source.config.DatasetId, addedSrc)

	bqInsertRows(ctx, t, source, existingFQN, []bqCdcRow{{ID: 1, Val: "existing-initial"}})

	appends := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS
	flowConnConfig := bqCdcFlowConnectionConfig(s, existingSrc, existingDst, bqCdcFlowParams{
		eventsFunction:    appends,
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
	})
	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "existing table initial snapshot landed", existingSrc, existingDst, "id,val")

	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(t, err)
	e2e.SignalWorkflow(ctx, env, model.FlowSignal, model.PauseSignal)
	e2e.EnvWaitFor(t, env, time.Minute, "paused workflow", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_PAUSED
	})

	e2e.SignalWorkflow(ctx, env, model.CDCDynamicPropertiesSignal, &protos.CDCFlowConfigUpdate{
		AdditionalTables: []*protos.TableMapping{{
			SourceTableIdentifier:      addedSourceID,
			DestinationTableIdentifier: s.DestinationTable(addedDst),
			BigqueryCdcEventsFunction:  appends,
		}},
		SkipInitialSnapshotForTableAdditions: true,
	})
	e2e.EnvWaitFor(t, env, 5*time.Minute, "resumed workflow after table addition", func() bool {
		return env.GetFlowStatus(t) == protos.FlowStatus_STATUS_RUNNING
	})
	checkpointAfterAddition := readBigQueryTableCursor(t, pool, flowConnConfig.FlowJobName, addedSourceID)
	require.False(t, checkpointAfterAddition.IsZero())

	bqInsertRows(ctx, t, source, addedFQN, []bqCdcRow{{ID: 1, Val: "added-cdc-1"}})
	bqInsertRows(ctx, t, source, existingFQN, []bqCdcRow{{ID: 2, Val: "existing-cdc-1"}})
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "added table CDC wave landed", addedSrc, addedDst, "id,val")
	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "existing table CDC continues after addition", existingSrc, existingDst, "id,val")
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, env.GetFlowStatus(t))

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Table_Add_Remove_Resync() {
	e2e.RunTableAddRemoveResync(s.GenericSuite.(e2e.ClickHouseSuite), s.tableChangesSource())
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Table_Resync_Skips_Pending_Batches() {
	e2e.RunTableResyncSkipsPendingBatches(s.GenericSuite.(e2e.ClickHouseSuite), s.tableChangesSource())
}

func (s BigQueryClickhouseSuite) tableChangesSource() e2e.TableChangesSource {
	t := s.T()
	source := s.Source().(*bigQuerySource)
	changes := protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES
	tableFQN := func(table string) string {
		return fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, e2e.AddSuffix(s, table))
	}
	return e2e.TableChangesSource{
		CreateTable: func(table string) string {
			createBigQueryCdcSourceTable(t.Context(), t, source, e2e.AddSuffix(s, table), true)
			return fmt.Sprintf("%s.%s", source.config.DatasetId, e2e.AddSuffix(s, table))
		},
		Mapping: func(sourceTableIdentifier string, dstTable string) *protos.TableMapping {
			return &protos.TableMapping{
				SourceTableIdentifier:      sourceTableIdentifier,
				DestinationTableIdentifier: dstTable,
				BigqueryCdcEventsFunction:  changes,
			}
		},
		Exclude: func(mapping *protos.TableMapping) *protos.TableMapping {
			mapping = proto.CloneOf(mapping)
			mapping.Exclude = []string{"updated_at"}
			return mapping
		},
		Configure: func(flowConnConfig *protos.FlowConnectionConfigs) {
			configureBigQueryCdcFlow(flowConnConfig, protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS)
		},
		Insert: func(table string, id int, val string) {
			bqInsertRows(t.Context(), t, source, tableFQN(table), []bqCdcRow{{ID: int64(id), Val: val}})
		},
		Delete: func(table string, id int) {
			bqDeleteRow(t.Context(), t, source, tableFQN(table), int64(id))
		},
		ExcludedColumn: "updated_at",
	}
}

// Test_BigQuery_CDC_Replication_State_Handler checks that the
// GetQueryCDCReplicationState API (flow/cmd/mirror_status.go) reports the same
// per-table sync/normalize progress as the underlying
// query_cdc_replication_state row it's read from.
func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Replication_State_Handler() {
	t := s.T()
	ctx := t.Context()

	source := s.Source().(*bigQuerySource)
	srcTable := e2e.AddSuffix(s, "cdc_repl_state_handler")
	dstTable := srcTable + "_dst"
	sourceTableIdentifier := fmt.Sprintf("%s.%s", source.config.DatasetId, srcTable)
	tableFQN := createBigQueryCdcSourceTable(ctx, t, source, srcTable, false)

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 1, Val: "initial-1"}})

	flowConnConfig := bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
		replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
		eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
	})

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNamesStaticSource(env, s, "initial snapshot landed", srcTable, dstTable, "id,val")

	bqInsertRows(ctx, t, source, tableFQN, []bqCdcRow{{ID: 2, Val: "wave-1"}})
	e2e.EnvWaitFor(t, env, 4*time.Minute, "CDC wave picked up", func() bool {
		rows, err := s.GetRows(dstTable, "id,val")
		if err != nil {
			t.Log(err)
			return false
		}
		return len(rows.Records) == 2
	})

	apiClient, err := e2e.NewApiClient()
	require.NoError(t, err)
	require.NoError(t, err)

	var handlerState *protos.QueryCDCReplicationState
	e2e.EnvWaitFor(t, env, 2*time.Minute, "table replication state handler reports normalized progress", func() bool {
		resp, err := apiClient.GetQueryCDCReplicationState(ctx, &protos.GetQueryCDCReplicationStateRequest{
			FlowJobName: flowConnConfig.FlowJobName,
		})
		if err != nil {
			t.Log(err)
			return false
		}
		for _, table := range resp.Tables {
			if table.SourceTableIdentifier == sourceTableIdentifier {
				handlerState = table
				break
			}
		}
		return handlerState != nil && handlerState.NormalizedBatchId > 0 && handlerState.LastNormalizedAt != nil
	})

	require.Equal(t, int64(1), handlerState.InsertsCount, "only the CDC-polled insert should be counted, not the initial snapshot row")
	require.Equal(t, int64(0), handlerState.UpdatesCount)
	require.Equal(t, int64(0), handlerState.DeletesCount)

	env.Cancel(ctx)
	e2e.RequireEnvCanceled(t, env)
}

func (s BigQueryClickhouseSuite) pauseDrainSource() e2e.PauseDrainSource {
	t := s.T()
	source := s.Source().(*bigQuerySource)
	insert := func(srcTable string, id int) {
		tableFQN := fmt.Sprintf("%s.%s.%s", source.config.ProjectId, source.config.DatasetId, srcTable)
		bqInsertRows(t.Context(), t, source, tableFQN, []bqCdcRow{{ID: int64(id), Val: "val"}})
	}
	return e2e.PauseDrainSource{
		Setup: func(srcTable string, dstTable string) *protos.FlowConnectionConfigs {
			createBigQueryCdcSourceTable(t.Context(), t, source, srcTable, false)
			insert(srcTable, 1)
			return bqCdcFlowConnectionConfig(s, srcTable, dstTable, bqCdcFlowParams{
				eventsFunction:    protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS,
				replicationMethod: protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_EVENTS,
			})
		},
		Insert: insert,
		Cols:   "id,val",
	}
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Pause_Drain_From_Running() {
	e2e.RunPauseDrainFromRunning(s.GenericSuite.(e2e.ClickHouseSuite), s.pauseDrainSource())
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Pause_Drain_From_Paused() {
	e2e.RunPauseDrainFromPaused(s.GenericSuite.(e2e.ClickHouseSuite), s.pauseDrainSource())
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Pause_Drain_Interrupted_By_Pause() {
	e2e.RunPauseDrainInterruptedByPause(s.GenericSuite.(e2e.ClickHouseSuite), s.pauseDrainSource())
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Pause_Drain_Repeated() {
	e2e.RunPauseDrainRepeated(s.GenericSuite.(e2e.ClickHouseSuite), s.pauseDrainSource())
}

func (s BigQueryClickhouseSuite) Test_BigQuery_CDC_Pause_Drain_Retries_Failed_Normalize() {
	e2e.RunPauseDrainRetriesFailedNormalize(s.GenericSuite.(e2e.ClickHouseSuite), s.pauseDrainSource())
}

func readBigQueryTableCursor(t *testing.T, pool *pgxpool.Pool, flowJobName string, sourceTableIdentifier string) time.Time {
	t.Helper()
	var cursorText string
	require.NoError(t, pool.QueryRow(
		t.Context(),
		"SELECT cursor_text FROM query_cdc_replication_state WHERE flow_name = $1 AND source_table_identifier = $2",
		flowJobName, sourceTableIdentifier,
	).Scan(&cursorText))
	cursor, err := time.Parse(time.RFC3339Nano, cursorText)
	require.NoError(t, err, "cursor_text should be a valid RFC3339Nano timestamp")
	return cursor
}

func fetchQueryCDCReplicationState(
	ctx context.Context, pool *pgxpool.Pool, flowJobName string, sourceTableIdentifier string,
) (connmetadata.QueryCDCReplicationState, error) {
	pgMetadata := connmetadata.NewPostgresMetadataFromCatalog(internal.LoggerFromCtx(ctx), shared.CatalogPool{Pool: pool})
	return pgMetadata.GetQueryCDCReplicationState(ctx, flowJobName, sourceTableIdentifier)
}

func queryCDCReplicationStateExists(
	ctx context.Context, pool *pgxpool.Pool, flowJobName string, sourceTableIdentifier string,
) (bool, error) {
	var exists bool
	err := pool.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM query_cdc_replication_state WHERE flow_name = $1 AND source_table_identifier = $2)",
		flowJobName, sourceTableIdentifier,
	).Scan(&exists)
	return exists, err
}
