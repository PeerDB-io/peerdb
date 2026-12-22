package connbigquery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	bqapi "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestPullQueryWindows(t *testing.T) {
	start := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	const window = 24 * time.Hour

	t.Run("walks bounded windows until it finds a watermark", func(t *testing.T) {
		safeUpper := start.Add(4 * window)
		watermark := start.Add(5 * window / 2)
		var windows [][2]time.Time

		bytesProcessed, nextCursor, err := pullQueryWindows(
			start, start.Add(window), safeUpper, window,
			func(lower, upper time.Time) (int64, time.Time, error) {
				windows = append(windows, [2]time.Time{lower, upper})
				if upper.After(watermark) {
					return int64(len(windows) * 10), watermark, nil
				}
				return int64(len(windows) * 10), lower, nil
			},
		)
		require.NoError(t, err)
		assert.Equal(t, int64(30), bytesProcessed)
		assert.Equal(t, watermark, nextCursor)
		assert.Equal(t, [][2]time.Time{
			{start, start.Add(window)},
			{start.Add(window), start.Add(2 * window)},
			{start.Add(2 * window), start.Add(3 * window)},
		}, windows)
	})

	t.Run("caps the final window and keeps cursor when all are empty", func(t *testing.T) {
		safeUpper := start.Add(5 * window / 2)
		var windows [][2]time.Time

		bytesProcessed, nextCursor, err := pullQueryWindows(
			start, start.Add(window), safeUpper, window,
			func(lower, upper time.Time) (int64, time.Time, error) {
				windows = append(windows, [2]time.Time{lower, upper})
				return int64(len(windows) * 10), lower, nil
			},
		)
		require.NoError(t, err)
		assert.Equal(t, int64(30), bytesProcessed)
		assert.Equal(t, start, nextCursor)
		assert.Equal(t, safeUpper, windows[len(windows)-1][1])
		for _, scanned := range windows {
			assert.LessOrEqual(t, scanned[1].Sub(scanned[0]), window)
		}
	})
}

func TestBigQueryRowToRecordItems(t *testing.T) {
	schema := bigquery.Schema{
		{Name: "id", Type: bigquery.IntegerFieldType},
		{Name: "name", Type: bigquery.StringFieldType},
		{Name: changeTypeColumnProjection, Type: bigquery.StringFieldType},
		{Name: changeTimestampColumnProjection, Type: bigquery.TimestampFieldType},
		{Name: changeIsForUpdateColumnProjection, Type: bigquery.BooleanFieldType},
	}
	qfields := make([]types.QField, len(schema))
	for i, f := range schema {
		qfields[i] = BigQueryFieldToQField(f)
	}
	row := []bigquery.Value{
		int64(1), "alice", bigQueryChangeTypeInsert, time.Now(), true,
	}

	items, err := bigQueryRowToRecordItems(schema, qfields, row)
	require.NoError(t, err)
	assert.Equal(t, types.QValueInt64{Val: 1}, items.GetColumnValue("id"))
	assert.Equal(t, types.QValueString{Val: "alice"}, items.GetColumnValue("name"))
	assert.Nil(t, items.GetColumnValue(changeTypeColumnProjection))
	assert.Nil(t, items.GetColumnValue(changeTimestampColumnProjection))
	assert.Nil(t, items.GetColumnValue(changeIsForUpdateColumnProjection))
	assert.Len(t, items.ColToVal, 2)
}

func TestLocateBigQueryChangeColumns(t *testing.T) {
	t.Run("PeerDB aliases", func(t *testing.T) {
		cols := locateBigQueryChangeColumns(bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType},
			{Name: changeTypeColumnProjection, Type: bigquery.StringFieldType},
			{Name: changeTimestampColumnProjection, Type: bigquery.TimestampFieldType},
			{Name: changeIsForUpdateColumnProjection, Type: bigquery.BooleanFieldType},
		})
		assert.Equal(t, bigQueryChangeColumns{changeType: 1, changeTimestamp: 2, isForUpdate: 3}, cols)
	})

	t.Run("original columns remain supported", func(t *testing.T) {
		cols := locateBigQueryChangeColumns(bigquery.Schema{
			{Name: changeTimestampColumnProjection, Type: bigquery.TimestampFieldType},
			{Name: changeTypeColumnProjection, Type: bigquery.StringFieldType},
		})
		assert.Equal(t, bigQueryChangeColumns{changeType: 1, changeTimestamp: 0, isForUpdate: -1}, cols)
	})
}

func TestPullColumnNames(t *testing.T) {
	schema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id"}, {Name: "secret"}, {Name: "name"},
		},
	}
	assert.Equal(t, []string{"id", "secret", "name"}, pullColumnNames(schema, nil))
	assert.Equal(t, []string{"id", "secret", "name"}, pullColumnNames(schema, map[string]struct{}{}))
	assert.Equal(t, []string{"id", "name"}, pullColumnNames(schema, map[string]struct{}{"secret": {}}))
}

func TestMissingSourceColumn(t *testing.T) {
	candidates := []string{"secret_column", "large_payload", "id"}

	err := &googleapi.Error{
		Code:    400,
		Message: "Unrecognized name: secret_column at [1:8]",
	}
	col, ok := missingSourceColumn(err, candidates)
	assert.True(t, ok)
	assert.Equal(t, "secret_column", col)

	col, ok = missingSourceColumn(fmt.Errorf("query failed: %w", err), candidates)
	assert.True(t, ok)
	assert.Equal(t, "secret_column", col)

	_, ok = missingSourceColumn(errors.New("some unrelated failure"), candidates)
	assert.False(t, ok)
	_, ok = missingSourceColumn(&googleapi.Error{Code: 404, Message: "secret_column"}, candidates)
	assert.False(t, ok)

	// Column not among candidates (e.g. already dropped, or a different query
	// entirely) must not be reported as newly missing.
	_, ok = missingSourceColumn(&googleapi.Error{Code: 400, Message: "Unrecognized name: other_col at [1:8]"}, candidates)
	assert.False(t, ok)
}

// The message shapes below were all captured from a live BigQuery table, driven through
// both a plain SELECT and the CHANGES(TABLE ...) query pullTableChanges issues.
func TestMissingSourceColumnMessageShapes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message string
		want    string
	}{{
		name:    "bare name, no similarly-named column in scope",
		message: "Unrecognized name: secret_column at [1:8]",
		want:    "secret_column",
	}, {
		// A rename leaves a similarly-named column in scope, so BigQuery suggests it;
		// the capture must not swallow the ";" that terminates the name.
		name:    "bare name with Did you mean suggestion",
		message: "Unrecognized name: secret_column; Did you mean secret_columns? at [1:8]",
		want:    "secret_column",
	}, {
		// Names needing quoting are echoed back backtick-wrapped.
		name:    "quoted name, no suggestion",
		message: "Unrecognized name: `my secret column` at [1:8]",
		want:    "my secret column",
	}, {
		name:    "quoted name with Did you mean suggestion",
		message: "Unrecognized name: `my secret column`; Did you mean my secret columns? at [1:8]",
		want:    "my secret column",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			col, ok := missingSourceColumn(
				&googleapi.Error{Code: 400, Message: tc.message},
				[]string{"id", tc.want},
			)
			assert.True(t, ok)
			assert.Equal(t, tc.want, col)
		})
	}
}

func TestFilterMissingColumns(t *testing.T) {
	columns := []string{"id", "secret_column", "large_payload"}
	assert.Equal(t, []string{"id", "large_payload"}, filterMissingColumns(columns,
		map[string]struct{}{"secret_column": {}}))
	assert.Equal(t, columns, filterMissingColumns(columns, nil))
}

func TestMissingColumnsFromSchema(t *testing.T) {
	columns := []string{"id", "secret_column", "large_payload"}
	schema := bigquery.Schema{
		{Name: "id"},
		{Name: "large_payload"},
		{Name: "new_source_column"},
	}
	assert.Equal(t, map[string]struct{}{"secret_column": {}}, missingColumnsFromSchema(columns, schema))
}

func TestBuildPullQuery(t *testing.T) {
	assert.Equal(t,
		"SELECT `id`, `name`, CONCAT(`_CHANGE_TYPE`, '') AS `_PEERDB_BIGQUERY_CHANGE_TYPE`, "+
			"TIMESTAMP_MICROS(UNIX_MICROS(`_CHANGE_TIMESTAMP`)) AS `_PEERDB_BIGQUERY_CHANGE_TIMESTAMP` "+
			"FROM APPENDS(TABLE `ds`.`tbl`, @start, @end)",
		buildEventsPullQuery("APPENDS", "`ds`.`tbl`", []string{"id", "name"}),
	)
	assert.Equal(t,
		"SELECT `id`, `name`, CONCAT(`_CHANGE_TYPE`, '') AS `_PEERDB_BIGQUERY_CHANGE_TYPE`, "+
			"TIMESTAMP_MICROS(UNIX_MICROS(`_CHANGE_TIMESTAMP`)) AS `_PEERDB_BIGQUERY_CHANGE_TIMESTAMP`, "+
			"IF(`_CHANGE_IS_FOR_UPDATE`, TRUE, FALSE) AS `_PEERDB_BIGQUERY_CHANGE_IS_FOR_UPDATE` "+
			"FROM CHANGES(TABLE `ds`.`tbl`, @start, @end)",
		buildEventsPullQuery("CHANGES", "`ds`.`tbl`", []string{"id", "name"}),
	)
	assert.Equal(t,
		"SELECT `id`, `name` FROM `ds`.`tbl` "+
			"WHERE TIMESTAMP(`updated_at`) > @start AND TIMESTAMP(`updated_at`) <= @end",
		buildWatermarkPullQuery("`ds`.`tbl`", "updated_at", []string{"id", "name"}),
	)
}

// fakeStorageReadServer serves one read session whose streams never run out of batches.
type fakeStorageReadServer struct {
	storagepb.UnimplementedBigQueryReadServer
	arrowSchema []byte
	arrowBatch  []byte
}

func (s *fakeStorageReadServer) CreateReadSession(
	_ context.Context, req *storagepb.CreateReadSessionRequest,
) (*storagepb.ReadSession, error) {
	streams := make([]*storagepb.ReadStream, req.PreferredMinStreamCount)
	for i := range streams {
		streams[i] = &storagepb.ReadStream{Name: fmt.Sprintf("stream-%d", i)}
	}
	return &storagepb.ReadSession{
		Schema: &storagepb.ReadSession_ArrowSchema{
			ArrowSchema: &storagepb.ArrowSchema{SerializedSchema: s.arrowSchema},
		},
		Streams: streams,
	}, nil
}

func (s *fakeStorageReadServer) ReadRows(
	_ *storagepb.ReadRowsRequest, stream storagepb.BigQueryRead_ReadRowsServer,
) error {
	for {
		if err := stream.Send(&storagepb.ReadRowsResponse{
			RowCount: 1,
			Rows: &storagepb.ReadRowsResponse_ArrowRecordBatch{
				ArrowRecordBatch: &storagepb.ArrowRecordBatch{SerializedRecordBatch: s.arrowBatch},
			},
		}); err != nil {
			return err
		}
	}
}

// newFakeStorageReadConnector returns a connector whose BigQuery client talks to in-process
// REST and Storage Read servers. Every query returns the same endless single-row batches.
func newFakeStorageReadConnector(t *testing.T) *BigQueryConnector {
	t.Helper()

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "payload", Type: arrow.BinaryTypes.String},
		{Name: changeTypeColumnProjection, Type: arrow.BinaryTypes.String},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	builder.Field(0).(*array.StringBuilder).Append(strings.Repeat("x", 64<<10))
	builder.Field(1).(*array.StringBuilder).Append(bigQueryChangeTypeInsert)
	record := builder.NewRecordBatch()
	defer record.Release()

	// BigQuery sends the schema and batch messages separately, without the end-of-stream marker
	const endOfStreamLen = 8
	var schemaBuf, streamBuf bytes.Buffer
	require.NoError(t, ipc.NewWriter(&schemaBuf, ipc.WithSchema(arrowSchema)).Close())
	writer := ipc.NewWriter(&streamBuf, ipc.WithSchema(arrowSchema))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	schemaBytes := schemaBuf.Bytes()[:schemaBuf.Len()-endOfStreamLen]
	batchBytes := streamBuf.Bytes()[len(schemaBytes) : streamBuf.Len()-endOfStreamLen]

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	storagepb.RegisterBigQueryReadServer(grpcServer, &fakeStorageReadServer{
		arrowSchema: schemaBytes, arrowBatch: batchBytes,
	})
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	tableSchema := &bqapi.TableSchema{Fields: []*bqapi.TableFieldSchema{
		{Name: "payload", Type: "STRING"},
		{Name: changeTypeColumnProjection, Type: "STRING"},
	}}
	jobRef := &bqapi.JobReference{ProjectId: "test-project", JobId: "test-job"}
	respond := func(response any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(response))
		}
	}
	mux := http.NewServeMux()
	// a page token makes the client switch from REST to Storage Read
	mux.Handle("POST /projects/{project}/queries", respond(&bqapi.QueryResponse{
		JobComplete: true, JobReference: jobRef, PageToken: "next", Schema: tableSchema,
	}))
	mux.Handle("GET /projects/{project}/jobs/{job}", respond(&bqapi.Job{
		JobReference: jobRef,
		Status:       &bqapi.JobStatus{State: "DONE"},
		Configuration: &bqapi.JobConfiguration{Query: &bqapi.JobConfigurationQuery{
			DestinationTable: &bqapi.TableReference{ProjectId: "test-project", DatasetId: "results", TableId: "result"},
		}},
	}))
	mux.Handle("GET /projects/{project}/datasets/{dataset}/tables/{table}", respond(&bqapi.Table{Schema: tableSchema}))
	restServer := httptest.NewServer(mux)
	t.Cleanup(restServer.Close)

	client, err := bigquery.NewClient(t.Context(), "test-project",
		option.WithEndpoint(restServer.URL), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.EnableStorageReadClient(t.Context(),
		option.WithEndpoint(listener.Addr().String()), option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))))

	return &BigQueryConnector{
		client:               client,
		projectID:            "test-project",
		logger:               internal.LoggerFromCtx(t.Context()),
		missingSourceColumns: make(map[string]map[string]struct{}),
	}
}

// A poll that fails partway through a result must not leave the client's Storage Read workers
// behind: each one holds a batch and keeps the iterator's buffered batches reachable, so a
// table that keeps failing would leak memory on every retry.
func TestPullReleasesStorageReadWorkersOnError(t *testing.T) {
	type addRecordFunc = func(context.Context, model.Record[model.RecordItems]) error
	start := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	columns := []string{"payload"}

	for _, tc := range []struct {
		pull func(context.Context, *BigQueryConnector, addRecordFunc) error
		name string
	}{
		{name: "appends", pull: func(ctx context.Context, c *BigQueryConnector, addRecord addRecordFunc) error {
			_, err := c.pullTableAppends(ctx, "ds.tbl", "dst", columns, start, end, addRecord)
			return err
		}},
		{name: "changes", pull: func(ctx context.Context, c *BigQueryConnector, addRecord addRecordFunc) error {
			_, err := c.pullTableChanges(ctx, "ds.tbl", "dst", columns, start, end, addRecord)
			return err
		}},
		{name: "query", pull: func(ctx context.Context, c *BigQueryConnector, addRecord addRecordFunc) error {
			_, _, err := c.pullTableQuery(ctx, "updated_at", "ds.tbl", "dst", columns, start, end, addRecord)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// registered first so that it runs last, after the client and servers are closed
			alreadyRunning := goleak.IgnoreCurrent()
			t.Cleanup(func() { goleak.VerifyNone(t, alreadyRunning) })

			c := newFakeStorageReadConnector(t)
			// same lifecycle as a poll: its context is canceled as soon as the pull fails
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			errRecord := errors.New("record rejected")
			err := tc.pull(ctx, c, func(context.Context, model.Record[model.RecordItems]) error {
				// let the workers fill the iterator's buffer and block behind it
				time.Sleep(200 * time.Millisecond)
				return errRecord
			})
			require.ErrorIs(t, err, errRecord)
		})
	}
}

// stuckArrowIterator fails once with err and then behaves as if a worker never exits.
type stuckArrowIterator struct {
	bigquery.ArrowIterator
	err error
}

func (it *stuckArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	if err := it.err; err != nil {
		it.err = nil
		return nil, err
	}
	return nil, context.Canceled
}

func TestStopStorageReadWorkersGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		c := &BigQueryConnector{logger: slog.New(slog.NewTextHandler(&logs, nil))}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		start := time.Now()
		c.stopStorageReadWorkers(ctx, "ds.tbl", &stuckArrowIterator{err: errors.New("stream broken")})
		require.Equal(t, storageReadStopTimeout, time.Since(start))

		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		require.Len(t, lines, 2)
		require.Contains(t, lines[0], "stream broken")
		require.Contains(t, lines[1], "Storage Read workers did not exit")
	})
}
