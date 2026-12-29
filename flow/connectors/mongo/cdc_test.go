package connmongo

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils/structured"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type iterationType int

const (
	// idle returns false on Next() with context.DeadlineExceeded
	idle iterationType = iota
	// insert returns true on Next() with a generated insert event
	insert
	// rawEvent returns true on Next() with the next event queued in mockChangeStream.rawEvents
	rawEvent
	// nullIdInsert returns true on Next() with an insert event whose documentKey._id
	// is null, which a decode worker rejects.
	nullIdInsert
	// unsupportedOp returns true on Next() with an event carrying an operationType
	// PullRecords does not replicate.
	unsupportedOp
	// fatal returns false on Next() with an error that is neither a timeout nor a
	// missing resume token, so PullRecords has to give up.
	fatal
	// retryChangeStream returns false on Next() with the server's RetryChangeStream (234)
	// error, which asks the client to reopen the stream from its resume token.
	retryChangeStream
	// idleNoReply returns false on Next() with context.DeadlineExceeded but leaves the resume
	// token where it was, like a stream whose server never replied before the timeout.
	idleNoReply
)

type mockChangeStream struct {
	err         error
	resumeToken bson.Raw
	current     bson.Raw

	idx          int
	iterations   []iterationType
	emittedTimes []time.Time
	rawEvents    []bson.Raw
	deadlines    []time.Duration
	inserts      int
	// beforeNext, when set, runs at the start of each Next() call with the index of the
	// iteration about to be served, letting a test interfere mid-pull.
	beforeNext func(idx int)

	t *testing.T
}

func newMockChangeStream(t *testing.T, iter ...iterationType) *mockChangeStream {
	t.Helper()
	return &mockChangeStream{t: t, iterations: iter}
}

func (cs *mockChangeStream) Next(ctx context.Context) bool {
	if cs.beforeNext != nil {
		cs.beforeNext(cs.idx)
	}
	// A real cursor cannot serve an event once its context is gone, whatever iterations
	// the test still had scripted.
	if err := ctx.Err(); err != nil {
		cs.err = err
		return false
	}
	if cs.idx >= len(cs.iterations) {
		cs.t.Fatalf("mockChangeStream: Next past end of mocked iterations (%d iterations)", len(cs.iterations))
	}
	var remaining time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		remaining = time.Until(deadline)
	}
	cs.deadlines = append(cs.deadlines, remaining)

	ts := time.Now()
	cs.emittedTimes = append(cs.emittedTimes, ts)

	label := cs.iterations[cs.idx]
	cs.idx++
	if label != idleNoReply {
		cs.resumeToken = toResumeToken(ts)
	}

	switch label {
	case insert:
		cs.current = newChangeEvent("insert", mockEventID(cs.inserts), ts)
		cs.inserts++
		cs.err = nil
		return true
	case nullIdInsert:
		cs.current = newChangeEvent("insert", nil, ts)
		cs.err = nil
		return true
	case unsupportedOp:
		cs.current = newChangeEvent("drop", "ev-dropped", ts)
		cs.err = nil
		return true
	case rawEvent:
		if len(cs.rawEvents) == 0 {
			cs.t.Fatal("mockChangeStream: rawEvent label with no queued events")
		}
		cs.current = cs.rawEvents[0]
		cs.rawEvents = cs.rawEvents[1:]
		cs.err = nil
		return true
	case idle, idleNoReply:
		cs.err = context.DeadlineExceeded
		return false
	case fatal:
		cs.err = errFatalChangeStream
		return false
	case retryChangeStream:
		cs.err = errRetryChangeStream
		return false
	default:
		cs.t.Fatalf("mockChangeStream: unknown label %d", label)
		return false
	}
}

var errFatalChangeStream = errors.New("mock change stream failure")

// errRetryChangeStream mirrors what the Go driver surfaces when a MongoDB 9.0 server retires an
// optimized-updateLookup cursor after the feature flag was turned off at runtime.
var errRetryChangeStream = mongo.CommandError{
	Code:    234,
	Name:    "RetryChangeStream",
	Message: "Optimized change-stream updateLookup was disabled; resuming on the legacy path",
}

func mockEventID(n int) string { return fmt.Sprintf("ev-%04d", n) }

// tokenAt is the checkpoint text corresponding to the resume token the mock exposed
// during its idx'th Next() call.
func (cs *mockChangeStream) tokenAt(idx int) string {
	cs.t.Helper()
	require.Less(cs.t, idx, len(cs.emittedTimes), "change stream never reached iteration %d", idx)
	return b64(toResumeToken(cs.emittedTimes[idx]))
}

// iterationOfToken maps a checkpoint back to the change stream iteration that produced
// it, which is what lets tests compare a committed offset against delivered records.
func (cs *mockChangeStream) iterationOfToken(text string) int {
	cs.t.Helper()
	for idx := range cs.emittedTimes {
		if b64(toResumeToken(cs.emittedTimes[idx])) == text {
			return idx
		}
	}
	cs.t.Fatalf("checkpoint %q does not match any resume token the change stream emitted", text)
	return -1
}

// replicableThrough is the _id of every event emitted at or before iteration idx that
// PullRecords is expected to replicate. An event that can never be decoded is included
// under a sentinel id, so that a checkpoint advancing past it shows up as a violation
// rather than passing silently.
func (cs *mockChangeStream) replicableThrough(idx int) []string {
	ids := make([]string, 0, idx+1)
	inserts := 0
	for _, iteration := range cs.iterations[:min(idx+1, len(cs.iterations))] {
		switch iteration {
		case insert:
			ids = append(ids, mockEventID(inserts))
			inserts++
		case nullIdInsert:
			ids = append(ids, "ev-undecodable")
		case idle, idleNoReply, unsupportedOp, fatal, retryChangeStream:
		}
	}
	return ids
}

func (cs *mockChangeStream) ResumeToken() bson.Raw { return cs.resumeToken }
func (cs *mockChangeStream) Err() error            { return cs.err }
func (cs *mockChangeStream) Current() bson.Raw     { return cs.current }
func (cs *mockChangeStream) Close() error          { return nil }

var _ ChangeStream = (*mockChangeStream)(nil)

type mockMetadataStore struct{ persisted []model.CdcCheckpoint }

func (ms *mockMetadataStore) SetLastOffset(_ context.Context, _ string, off model.CdcCheckpoint) error {
	ms.persisted = append(ms.persisted, off)
	return nil
}

func drainMongoCDCRecordsAsync(t *testing.T, stream *model.CDCStream[model.RecordItems]) {
	t.Helper()
	go func() {
		for range stream.GetRecords() {
		}
	}()
}

func newInsertChangeEvent(id bson.ObjectID, ts time.Time) bson.Raw {
	return newChangeEvent("insert", id, ts)
}

// newChangeEvent builds a change event shaped the way the connector's aggregation
// pipeline projects it.
func newChangeEvent(operationType string, id any, ts time.Time) bson.Raw {
	wallTime := ts.UTC().Truncate(time.Millisecond)
	event, _ := bson.Marshal(bson.D{
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "db"},
			{Key: "coll", Value: "coll"},
		}},
		{Key: "operationType", Value: operationType},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "fullDocument", Value: bson.D{
			{Key: "_id", Value: id},
			{Key: "val", Value: "test"},
		}},
		{Key: "clusterTime", Value: toBsonTs(ts)},
		{Key: "wallTime", Value: wallTime},
	})
	return event
}

func newDDLChangeEvent(op string, db string, coll string, ts time.Time) bson.Raw {
	wallTime := ts.UTC().Truncate(time.Millisecond)
	event, _ := bson.Marshal(bson.D{
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: db},
			{Key: "coll", Value: coll},
		}},
		{Key: "operationType", Value: op},
		{Key: "clusterTime", Value: toBsonTs(ts)},
		{Key: "wallTime", Value: wallTime},
	})
	return event
}

// captureSlog redirects the default slog logger for the duration of the test. That is
// where the Alerter writes its user-facing log lines, and where internal.LoggerFromCtx
// sends the connector's own logging.
func captureSlog(t *testing.T) *strings.Builder {
	t.Helper()
	var buf strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func TestChangeStreamIdleConnectionAdvancesOffset(t *testing.T) {
	ctx := t.Context()

	mockCS := newMockChangeStream(t, idle, idle, insert, idle)
	mockStore := &mockMetadataStore{}
	connector := &MongoConnector{
		logger: internal.LoggerFromCtx(t.Context()),
		createChangeStream: func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			return mockCS, nil
		},
		metadataStore: mockStore,
	}

	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            "test_mongo_idle",
		RecordStream:           model.NewCDCStream[model.RecordItems](100),
		TableNameMapping:       map[string]model.SourceTableMapping{"db.coll": {Name: "db_coll"}},
		TableNameSchemaMapping: map[string]*protos.TableSchema{},
		MaxBatchSize:           10000,
		IdleTimeout:            time.Minute,
	}
	drainMongoCDCRecordsAsync(t, req.RecordStream)

	require.NoError(t, connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req))
	require.Len(t, mockStore.persisted, 2)
	require.Equal(t, b64(toResumeToken(mockCS.emittedTimes[0])), mockStore.persisted[0].Text)
	require.Equal(t, b64(toResumeToken(mockCS.emittedTimes[1])), mockStore.persisted[1].Text)
	require.Equal(t, b64(toResumeToken(mockCS.emittedTimes[3])), req.RecordStream.GetLastCheckpoint().Text)
}

func TestChangeStreamRecreationFailureReturnsError(t *testing.T) {
	ctx := t.Context()

	// idle triggers the DeadlineExceeded path for the mock, which closes
	// the stream and calls createChangeStream again.
	mockCS := newMockChangeStream(t, idle)
	mockStore := &mockMetadataStore{}
	streamCreations := 0
	connector := &MongoConnector{
		logger: internal.LoggerFromCtx(t.Context()),
		createChangeStream: func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			streamCreations++
			if streamCreations == 1 {
				return mockCS, nil
			}
			return nil, errors.New("stream creation failed")
		},
		metadataStore: mockStore,
	}

	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            "test_mongo_recreate_failure",
		RecordStream:           model.NewCDCStream[model.RecordItems](100),
		TableNameMapping:       map[string]model.SourceTableMapping{"db.coll": {Name: "db_coll"}},
		TableNameSchemaMapping: map[string]*protos.TableSchema{},
		MaxBatchSize:           10000,
		IdleTimeout:            time.Minute,
	}
	drainMongoCDCRecordsAsync(t, req.RecordStream)

	err = connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req)
	require.ErrorContains(t, err, "failed to recreate change stream")
	require.ErrorContains(t, err, "stream creation failed")
	require.Equal(t, 2, streamCreations)
	require.Len(t, mockStore.persisted, 1)
	require.Equal(t, b64(toResumeToken(mockCS.emittedTimes[0])), mockStore.persisted[0].Text)
}

func TestRetryChangeStreamErrorRecovery(t *testing.T) {
	ctx := t.Context()
	logs := captureSlog(t)

	// The server retires the cursor with RetryChangeStream; expect changestream to be recreated
	mockCS := newMockChangeStream(t, insert, retryChangeStream, insert, idle)
	mockStore := &mockMetadataStore{}
	streamCreations := 0
	connector := &MongoConnector{
		logger: internal.LoggerFromCtx(t.Context()),
		createChangeStream: func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			streamCreations++
			return mockCS, nil
		},
		metadataStore: mockStore,
	}

	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            "test_mongo_retry_change_stream",
		RecordStream:           model.NewCDCStream[model.RecordItems](100),
		TableNameMapping:       map[string]model.SourceTableMapping{"db.coll": {Name: "db_coll"}},
		TableNameSchemaMapping: map[string]*protos.TableSchema{},
		MaxBatchSize:           10000,
		IdleTimeout:            time.Minute,
	}
	drainMongoCDCRecordsAsync(t, req.RecordStream)

	require.NoError(t, connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req))
	require.Equal(t, 2, streamCreations)
	require.Equal(t, 2, mockCS.inserts)
	require.Equal(t, mockCS.tokenAt(3), req.RecordStream.GetLastCheckpoint().Text)
	require.Contains(t, logs.String(), "recreated change stream because server requested a retry")
	require.NotContains(t, logs.String(), "change stream error")
}

func TestRetryChangeStreamRecoveriesAreBounded(t *testing.T) {
	ctx := t.Context()

	// A server that keeps retiring fresh cursors must not loop forever: surface as error after maxRetryChangeStreamReopens
	iterations := make([]iterationType, 0, maxRetryChangeStreamReopens+1)
	for range maxRetryChangeStreamReopens + 1 {
		iterations = append(iterations, retryChangeStream)
	}
	mockCS := newMockChangeStream(t, iterations...)
	streamCreations := 0
	connector := &MongoConnector{
		logger: internal.LoggerFromCtx(t.Context()),
		createChangeStream: func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			streamCreations++
			return mockCS, nil
		},
		metadataStore: &mockMetadataStore{},
	}

	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:            "test_mongo_retry_change_stream_bounded",
		RecordStream:           model.NewCDCStream[model.RecordItems](100),
		TableNameMapping:       map[string]model.SourceTableMapping{"db.coll": {Name: "db_coll"}},
		TableNameSchemaMapping: map[string]*protos.TableSchema{},
		MaxBatchSize:           10000,
		IdleTimeout:            time.Minute,
	}
	drainMongoCDCRecordsAsync(t, req.RecordStream)

	err = connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req)
	require.ErrorContains(t, err, "change stream error: (RetryChangeStream) Optimized change-stream updateLookup was disabled")
	var cmdErr mongo.CommandError
	require.ErrorAs(t, err, &cmdErr)
	require.Equal(t, int32(234), cmdErr.Code)
	require.Equal(t, maxRetryChangeStreamReopens+1, streamCreations)
}

func TestChangeStreamReportsCollectionDDLToUser(t *testing.T) {
	ctx := t.Context()

	// installed before the connector logger is built, since LoggerFromCtx wraps
	// whatever slog.Default() is at construction time
	logs := captureSlog(t)

	// the catalog pool is non-nil but never reachable. pgxpool connects lazily, so this
	// is enough for PullRecords to build a real Alerter, while the insert into
	// flow_errors fails immediately rather than blocking the test.
	pool, err := pgxpool.New(ctx, "postgres://peerdb:peerdb@127.0.0.1:1/peerdb")
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	// drop and rename are collection DDL and must reach the user; dropIndexes is also
	// unsupported but is not collection DDL, so it must stay internal
	// the trailing insert matters: a batch with no records treats idle as a stream
	// recreation rather than a return, so DDL-only input never terminates the pull
	ts := time.Now()
	mockCS := newMockChangeStream(t, rawEvent, rawEvent, rawEvent, insert, idle)
	mockCS.rawEvents = []bson.Raw{
		newDDLChangeEvent("drop", "db", "coll", ts),
		newDDLChangeEvent("rename", "db", "other", ts),
		newDDLChangeEvent("dropIndexes", "db", "coll", ts),
	}
	connector := &MongoConnector{
		logger: internal.LoggerFromCtx(ctx),
		createChangeStream: func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			return mockCS, nil
		},
		metadataStore: &mockMetadataStore{},
	}

	otelManager, err := otel_metrics.NewOtelManager(ctx, "test", false, nil)
	require.NoError(t, err)

	req := &model.PullRecordsRequest[model.RecordItems]{
		FlowJobName:  "test_mongo_ddl",
		RecordStream: model.NewCDCStream[model.RecordItems](100),
		// both namespaces must be mapped, otherwise the events are dropped by the
		// destination-table guard before reaching the unsupported-operation branch
		TableNameMapping: map[string]model.SourceTableMapping{
			"db.coll":  {Name: "db_coll"},
			"db.other": {Name: "db_other"},
		},
		TableNameSchemaMapping: map[string]*protos.TableSchema{},
		MaxBatchSize:           10000,
		IdleTimeout:            time.Minute,
	}
	drainMongoCDCRecordsAsync(t, req.RecordStream)

	require.NoError(t, connector.PullRecords(ctx, shared.CatalogPool{Pool: pool}, otelManager, req))

	out := logs.String()

	// the Alerter is always available in production, so the fallback must not be taken
	require.NotContains(t, out, "Alerter not initialized")

	// InsertFlowLog logs every row before writing it, so this covers both the severity
	// that lands in flow_errors.error_type and the message the user will read
	require.Contains(t, out, "[warn] drop event on db.coll: collection DDL is not replicated")
	require.Contains(t, out, "[warn] rename event on db.other: collection DDL is not replicated")
	require.Equal(t, 2, strings.Count(out, "inserting user-facing flow log"))

	// dropIndexes did reach the same branch, so the absence of a third user-facing log
	// above is the operation-type filter working, not a missing event
	require.Contains(t, out, "unsupported operation type 'dropIndexes'")
}

func b64(raw bson.Raw) string {
	return base64.StdEncoding.EncodeToString(raw)
}

func toBsonTs(ts time.Time) bson.Timestamp {
	return bson.Timestamp{T: uint32(ts.Unix()), I: uint32(ts.Nanosecond())}
}

func toResumeToken(ts time.Time) bson.Raw {
	t := toBsonTs(ts)
	keyString := make([]byte, 9)
	keyString[0] = byte(kTimestamp)
	binary.BigEndian.PutUint64(keyString[1:], uint64(t.T)<<32|uint64(t.I))
	raw, _ := bson.Marshal(bson.D{{Key: "_data", Value: hex.EncodeToString(keyString)}})
	return raw
}

func TestResumeTokenHelpersRoundTrip(t *testing.T) {
	ts := time.Now().UTC()
	rt := toResumeToken(ts)
	bsonTs, err := decodeTimestampFromResumeToken(rt)
	require.NoError(t, err)
	require.Equal(t, toBsonTs(ts), bsonTs)
}

func TestCreatePipeline(t *testing.T) {
	tableNameMapping := map[string]model.SourceTableMapping{"db.coll": {Name: "db_coll"}}

	// lookupInPipeline returns the first value found at the given path in any pipeline stage.
	lookupInPipeline := func(t *testing.T, pipeline mongo.Pipeline, path ...string) bson.RawValue {
		t.Helper()
		for _, stage := range pipeline {
			raw, err := bson.Marshal(stage)
			require.NoError(t, err)
			if value, err := bson.Raw(raw).LookupErr(path...); err == nil {
				return value
			}
		}
		return bson.RawValue{}
	}

	excludedOpsInPipeline := func(t *testing.T, pipeline mongo.Pipeline) []string {
		t.Helper()
		ninValue := lookupInPipeline(t, pipeline, "$match", "operationType", "$nin")
		if ninValue.IsZero() {
			return nil
		}
		values, err := ninValue.Array().Values()
		require.NoError(t, err)
		ops := make([]string, 0, len(values))
		for _, value := range values {
			ops = append(ops, value.StringValue())
		}
		return ops
	}

	requireProjectFields := func(t *testing.T, pipeline mongo.Pipeline) {
		t.Helper()
		for _, field := range []string{"operationType", "clusterTime", "documentKey", "fullDocument", "ns"} {
			require.False(t, lookupInPipeline(t, pipeline, "$project", field).IsZero())
		}
	}

	t.Run("pipeline without filters", func(t *testing.T) {
		pipeline, err := createPipeline(nil, nil)
		require.NoError(t, err)

		requireProjectFields(t, pipeline)
		require.True(t, lookupInPipeline(t, pipeline, "$match").IsZero())
	})

	t.Run("pipeline with table mapping", func(t *testing.T) {
		pipeline, err := createPipeline(tableNameMapping, nil)
		require.NoError(t, err)

		requireProjectFields(t, pipeline)
		require.Equal(t, "db", lookupInPipeline(t, pipeline, "$match", "$or", "0", "$and", "0", "ns.db").StringValue())
		require.Equal(t, "coll", lookupInPipeline(t, pipeline, "$match", "$or", "0", "$and", "1", "ns.coll", "$in", "0").StringValue())
		require.Empty(t, excludedOpsInPipeline(t, pipeline))
	})

	t.Run("pipeline with excluded operation types", func(t *testing.T) {
		pipeline, err := createPipeline(nil, []operationType{operationTypeDelete})
		require.NoError(t, err)

		requireProjectFields(t, pipeline)
		require.Equal(t, []string{"delete"}, excludedOpsInPipeline(t, pipeline))
		require.Empty(t, lookupInPipeline(t, pipeline, "$match", "$or", "0", "$and", "1", "ns.coll", "$in", "0"))
		require.Empty(t, lookupInPipeline(t, pipeline, "$match", "$or", "0", "$and", "0", "ns.db"))
	})

	// preimageTablesInPipeline returns the tables whose deletes the projection carries the pre-image for.
	preimageTablesInPipeline := func(t *testing.T, pipeline mongo.Pipeline) []string {
		t.Helper()
		tablesValue := lookupInPipeline(t, pipeline, "$project", "fullDocumentBeforeChange", "$cond", "if", "$and", "1", "$in", "1")
		if tablesValue.IsZero() {
			return nil
		}
		values, err := tablesValue.Array().Values()
		require.NoError(t, err)
		tables := make([]string, 0, len(values))
		for _, value := range values {
			tables = append(tables, value.StringValue())
		}
		return tables
	}
	preimageTableNameMapping := map[string]model.SourceTableMapping{
		"db.coll":  {Name: "db_coll", MongoConfiguration: &protos.MongoTableConfig{DeletePreimage: true}},
		"db.other": {Name: "db_other", MongoConfiguration: &protos.MongoTableConfig{DeletePreimage: false}},
		"db.plain": {Name: "db_plain"},
		"db2.coll": {Name: "db2_coll", MongoConfiguration: &protos.MongoTableConfig{DeletePreimage: true}},
	}

	t.Run("pipeline without delete pre-images does not project the pre-image", func(t *testing.T) {
		pipeline, err := createPipeline(tableNameMapping, nil)
		require.NoError(t, err)

		require.True(t, lookupInPipeline(t, pipeline, "$project", "fullDocumentBeforeChange").IsZero())
	})

	t.Run("pipeline with delete pre-images projects them for deletes of those tables only", func(t *testing.T) {
		pipeline, err := createPipeline(preimageTableNameMapping, nil)
		require.NoError(t, err)

		requireProjectFields(t, pipeline)
		require.Equal(t, "delete",
			lookupInPipeline(t, pipeline, "$project", "fullDocumentBeforeChange", "$cond", "if", "$and", "0", "$eq", "1").StringValue())
		require.Equal(t, []string{"db.coll", "db2.coll"}, preimageTablesInPipeline(t, pipeline))
		require.Equal(t, "$$REMOVE",
			lookupInPipeline(t, pipeline, "$project", "fullDocumentBeforeChange", "$cond", "else").StringValue())
	})

	t.Run("pipeline with excluded deletes does not project the pre-image", func(t *testing.T) {
		pipeline, err := createPipeline(preimageTableNameMapping, []operationType{operationTypeDelete})
		require.NoError(t, err)

		require.True(t, lookupInPipeline(t, pipeline, "$project", "fullDocumentBeforeChange").IsZero())
		require.Empty(t, tablesWithDeletePreimage(preimageTableNameMapping, []operationType{operationTypeDelete}))
	})
}

func TestExcludedOperationTypes(t *testing.T) {
	envKey := "PEERDB_MONGODB_EXCLUDED_OPERATION_TYPES"
	resolve := func(t *testing.T, env map[string]string) ([]operationType, error) {
		t.Helper()
		env["PEERDB_MONGODB_NUM_PARALLEL_DECODE_THREADS"] = "1"
		env["PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN"] = "false"
		connector := &MongoConnector{logger: internal.LoggerFromCtx(t.Context())}
		if err := connector.SetupReplConn(t.Context(), env); err != nil {
			return nil, err
		}
		return connector.excludedOps, nil
	}

	t.Run("valid operation types", func(t *testing.T) {
		ops, err := resolve(t, map[string]string{envKey: "Delete, UPDATE"})
		require.NoError(t, err)
		require.Equal(t, []operationType{operationTypeDelete, operationTypeUpdate}, ops)
	})

	t.Run("empty", func(t *testing.T) {
		ops, err := resolve(t, map[string]string{envKey: ""})
		require.NoError(t, err)
		require.Empty(t, ops)
	})

	t.Run("invalid operation type is ignored", func(t *testing.T) {
		ops, err := resolve(t, map[string]string{envKey: "delete,drop"})
		require.NoError(t, err)
		require.Equal(t, []operationType{operationTypeDelete}, ops)
	})

	t.Run("bad input is ignored", func(t *testing.T) {
		ops, err := resolve(t, map[string]string{envKey: "123, bad input"})
		require.NoError(t, err)
		require.Empty(t, ops)
	})
}

func TestDecodeEvent(t *testing.T) {
	id := bson.NewObjectID()
	insertTs := time.Now().UTC()
	insertWallTime := insertTs.Truncate(time.Millisecond)
	deleteTs := time.Now().Add(time.Second).UTC()

	mustMarshal := func(v any) bson.Raw {
		t.Helper()
		raw, err := bson.Marshal(v)
		require.NoError(t, err)
		return raw
	}

	deleteRaw := mustMarshal(bson.D{
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "db"},
			{Key: "coll", Value: "coll"},
		}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "clusterTime", Value: toBsonTs(deleteTs)},
	})

	preimageDocument := mustMarshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "createdAt", Value: insertWallTime},
	})

	deleteWithPreimageRaw := mustMarshal(bson.D{
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "db"},
			{Key: "coll", Value: "coll"},
		}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "fullDocumentBeforeChange", Value: preimageDocument},
		{Key: "clusterTime", Value: toBsonTs(deleteTs)},
	})

	deleteWithNullFullDocRaw := mustMarshal(bson.D{
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "db"},
			{Key: "coll", Value: "coll"},
		}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "fullDocument", Value: nil},
		{Key: "clusterTime", Value: toBsonTs(deleteTs)},
	})

	fullDocument := mustMarshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "val", Value: "test"},
	})

	cases := []struct {
		name    string
		wantErr string
		raw     bson.Raw
		want    ChangeEvent
	}{
		{
			name: "insert populates every field",
			raw:  newInsertChangeEvent(id, insertTs),
			want: ChangeEvent{
				Ns:            Namespace{Db: "db", Coll: "coll"},
				OperationType: "insert",
				DocumentKey:   mustMarshal(bson.D{{Key: "_id", Value: id}}),
				FullDocument:  &fullDocument,
				ClusterTime:   toBsonTs(insertTs),
				WallTime:      &insertWallTime,
			},
		},
		{
			name: "delete omits fullDocument",
			raw:  deleteRaw,
			want: ChangeEvent{
				Ns:            Namespace{Db: "db", Coll: "coll"},
				OperationType: "delete",
				DocumentKey:   mustMarshal(bson.D{{Key: "_id", Value: id}}),
				FullDocument:  nil,
				ClusterTime:   toBsonTs(deleteTs),
			},
		},
		{ // Behaviour before go.mongodb.org/mongo-driver/v2 v2.6.0
			name: "delete with null fullDocument decodes as a delete with nil fullDocument",
			raw:  deleteWithNullFullDocRaw,
			want: ChangeEvent{
				Ns:            Namespace{Db: "db", Coll: "coll"},
				OperationType: "delete",
				DocumentKey:   mustMarshal(bson.D{{Key: "_id", Value: id}}),
				FullDocument:  nil,
				ClusterTime:   toBsonTs(deleteTs),
			},
		},
		{
			name: "delete carries fullDocumentBeforeChange when the collection has pre-images",
			raw:  deleteWithPreimageRaw,
			want: ChangeEvent{
				Ns:                       Namespace{Db: "db", Coll: "coll"},
				OperationType:            "delete",
				DocumentKey:              mustMarshal(bson.D{{Key: "_id", Value: id}}),
				FullDocument:             nil,
				FullDocumentBeforeChange: &preimageDocument,
				ClusterTime:              toBsonTs(deleteTs),
			},
		},
		{
			name: "empty document decodes to zero value",
			raw:  mustMarshal(bson.D{}),
			want: ChangeEvent{},
		},
		{
			name:    "invalid bson returns wrapped error",
			raw:     bson.Raw{0x05, 0x00, 0x00, 0x00, 0xff},
			wantErr: "failed to decode change stream document",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got ChangeEvent
			err := decodeEvent(tc.raw, &got)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCreatePipelineProjectsWallTime(t *testing.T) {
	pipeline, err := createPipeline(nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, pipeline)

	projectStage := pipeline[len(pipeline)-1]
	require.Len(t, projectStage, 1)
	projectFields, ok := projectStage[0].Value.(bson.D)
	require.True(t, ok)
	require.Contains(t, projectFields, bson.E{Key: "wallTime", Value: 1})
}

// Verifies a delete carries its pre-image when one is available, in the `doc` column or projected onto
// the structured columns, falls back to the empty document when it is not, and that no other operation
// type ever uses it.
func TestDecodeEventDeletePreimage(t *testing.T) {
	id := bson.NewObjectID()
	mustMarshal := func(v any) bson.Raw {
		t.Helper()
		raw, err := bson.Marshal(v)
		require.NoError(t, err)
		return raw
	}

	preimage := mustMarshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "name", Value: "Ada"},
		{Key: "age", Value: int32(36)},
	})
	documentKey := mustMarshal(bson.D{{Key: "_id", Value: id}})

	c := &MongoConnector{logger: internal.LoggerFromCtx(t.Context())}
	req := &model.PullRecordsRequest[model.RecordItems]{InternalVersion: shared.InternalVersion_Latest}
	projector, err := newStructuredSchemaProjector(structuredTestColumns(), nil, true)
	require.NoError(t, err)
	structuredProjectors := map[string]*structured.SchemaProjector{"db.coll": projector}

	decodeOne := func(
		t *testing.T, event encodedMongoEvent, projectors map[string]*structured.SchemaProjector,
	) model.Record[model.RecordItems] {
		t.Helper()
		records, err := c.decodeEvent([]encodedMongoEvent{event}, req, projectors)
		require.NoError(t, err)
		require.Len(t, records, 1)
		return records[0]
	}
	deleteItems := func(t *testing.T, record model.Record[model.RecordItems]) model.RecordItems {
		t.Helper()
		del, ok := record.(*model.DeleteRecord[model.RecordItems])
		require.True(t, ok, "expected a delete record, got %T", record)
		return del.Items
	}
	docColumn := func(t *testing.T, items model.RecordItems) string {
		t.Helper()
		value := items.GetColumnValue(DefaultFullDocumentColumnName)
		require.NotNil(t, value)
		doc, ok := value.Value().(string)
		require.True(t, ok)
		return doc
	}
	event := func(op operationType, maybeBeforeDocument *bson.Raw) encodedMongoEvent {
		return encodedMongoEvent{
			documentKey:          documentKey,
			maybeBeforeDocument:  maybeBeforeDocument,
			operationType:        op,
			sourceTableName:      "db.coll",
			destinationTableName: "coll",
		}
	}

	t.Run("pre-image populates the doc column", func(t *testing.T) {
		doc := docColumn(t, deleteItems(t, decodeOne(t, event(operationTypeDelete, &preimage), nil)))
		require.Contains(t, doc, `"name":"Ada"`)
		require.Contains(t, doc, `"age":36`)
	})

	t.Run("no pre-image keeps the empty document", func(t *testing.T) {
		doc := docColumn(t, deleteItems(t, decodeOne(t, event(operationTypeDelete, nil), nil)))
		require.JSONEq(t, "{}", doc)
	})

	t.Run("pre-image populates the structured columns", func(t *testing.T) {
		items := deleteItems(t, decodeOne(t, event(operationTypeDelete, &preimage), structuredProjectors))
		require.Equal(t, types.QValueString{Val: "Ada"}, items.GetColumnValue("name"))
		require.Equal(t, types.QValueInt64{Val: 36}, items.GetColumnValue("age"))
	})

	t.Run("no pre-image leaves the structured columns null", func(t *testing.T) {
		items := deleteItems(t, decodeOne(t, event(operationTypeDelete, nil), structuredProjectors))
		require.Equal(t, types.QValueNull(types.QValueKindString), items.GetColumnValue("name"))
		require.Equal(t, types.QValueNull(types.QValueKindInt64), items.GetColumnValue("age"))
	})

	t.Run("pre-image is never used for an update without fullDocument", func(t *testing.T) {
		record := decodeOne(t, event(operationTypeUpdate, &preimage), nil)
		update, ok := record.(*model.UpdateRecord[model.RecordItems])
		require.True(t, ok, "expected an update record, got %T", record)
		require.JSONEq(t, "{}", docColumn(t, update.NewItems))
	})
}

// Verifies every CDC record carries the database its event comes from when
// PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN is enabled, and none does otherwise.
func TestPullRecordsSourceSchemaAsDestinationColumn(t *testing.T) {
	id := bson.NewObjectID()
	databases := []string{"tenant_a", "tenant_b"}
	operations := []operationType{operationTypeInsert, operationTypeUpdate, operationTypeReplace, operationTypeDelete}

	pull := func(t *testing.T, enabled bool, structuredIngestion bool) []model.Record[model.RecordItems] {
		t.Helper()
		connector := &MongoConnector{logger: internal.LoggerFromCtx(t.Context()), metadataStore: &mockMetadataStore{}}
		require.NoError(t, connector.SetupReplConn(t.Context(), map[string]string{
			"PEERDB_MONGODB_EXCLUDED_OPERATION_TYPES":    "",
			"PEERDB_MONGODB_NUM_PARALLEL_DECODE_THREADS": "1",
			"PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN": strconv.FormatBool(enabled),
		}))

		// Both tenants use the same _id and the same destination table: only the database tells them apart.
		var events []bson.Raw
		for _, database := range databases {
			for _, operation := range operations {
				event := bson.D{
					{Key: "ns", Value: bson.D{{Key: "db", Value: database}, {Key: "coll", Value: "events"}}},
					{Key: "operationType", Value: string(operation)},
					{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "clusterTime", Value: toBsonTs(time.Now())},
				}
				if operation != operationTypeDelete {
					event = append(event, bson.E{Key: "fullDocument", Value: bson.D{
						{Key: "_id", Value: id}, {Key: "name", Value: "Ada"},
					}})
				}
				raw, err := bson.Marshal(event)
				require.NoError(t, err)
				events = append(events, raw)
			}
		}
		connector.createChangeStream = func(
			context.Context, mongo.Pipeline, ...options.Lister[options.ChangeStreamOptions],
		) (ChangeStream, error) {
			return &fixedChangeStream{events: events}, nil
		}

		mapping := model.SourceTableMapping{Name: "events"}
		schemas := map[string]*protos.TableSchema{}
		if structuredIngestion {
			mapping.StructuredIngestionConfiguration = &protos.StructuredIngestionTableConfig{Enabled: true}
			schemas["events"] = &protos.TableSchema{Columns: []*protos.FieldDescription{
				{Name: DefaultDocumentKeyColumnName, Type: string(types.QValueKindString)},
				{Name: "name", Type: string(types.QValueKindString), Nullable: true},
			}}
		}
		req := &model.PullRecordsRequest[model.RecordItems]{
			FlowJobName:            t.Name(),
			RecordStream:           model.NewCDCStream[model.RecordItems](len(events)),
			TableNameMapping:       map[string]model.SourceTableMapping{"tenant_a.events": mapping, "tenant_b.events": mapping},
			TableNameSchemaMapping: schemas,
			MaxBatchSize:           uint32(len(events)),
			IdleTimeout:            time.Minute,
			InternalVersion:        shared.InternalVersion_Latest,
		}
		otelManager, err := otel_metrics.NewOtelManager(t.Context(), "test", false, nil)
		require.NoError(t, err)
		require.NoError(t, connector.PullRecords(t.Context(), shared.CatalogPool{}, otelManager, req))

		var records []model.Record[model.RecordItems]
		for record := range req.RecordStream.GetRecords() {
			records = append(records, record)
		}
		require.Len(t, records, len(databases)*len(operations))
		return records
	}

	for _, structuredIngestion := range []bool{false, true} {
		t.Run(fmt.Sprintf("structuredIngestion=%t", structuredIngestion), func(t *testing.T) {
			t.Run("enabled", func(t *testing.T) {
				for i, record := range pull(t, true, structuredIngestion) {
					require.Equal(t, types.QValueString{Val: databases[i/len(operations)]},
						record.GetItems().GetColumnValue(sourceSchemaColumnName), "record %d (%T)", i, record)
				}
			})
			t.Run("disabled", func(t *testing.T) {
				for i, record := range pull(t, false, structuredIngestion) {
					require.Nil(t, record.GetItems().GetColumnValue(sourceSchemaColumnName), "record %d (%T)", i, record)
				}
			})
		})
	}
}

// fixedChangeStream is a ChangeStream that returns the given events in order.
type fixedChangeStream struct {
	events  []bson.Raw
	current bson.Raw
}

func (cs *fixedChangeStream) Next(context.Context) bool {
	if len(cs.events) == 0 {
		return false
	}
	cs.current, cs.events = cs.events[0], cs.events[1:]
	return true
}

func (cs *fixedChangeStream) ResumeToken() bson.Raw { return toResumeToken(time.Now()) }
func (cs *fixedChangeStream) Err() error            { return context.DeadlineExceeded }
func (cs *fixedChangeStream) Current() bson.Raw     { return cs.current }
func (cs *fixedChangeStream) Close() error          { return nil }
