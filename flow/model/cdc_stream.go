package model

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
)

type CDCStream[T Items] struct {
	// empty signal to indicate if the records are going to be empty or not.
	emptySignal chan struct{}
	records     chan Record[T]

	firstRowCommitTime time.Time

	// lastCheckpointText is used for mysql GTID and MongoDB ResumeToken
	lastCheckpointText string
	// Schema changes from slot
	SchemaDeltas []*protos.TableSchemaDelta
	// lastCheckpointID is the last ID of the commit that corresponds to this batch.
	lastCheckpointID int64
	// atomic since sources that buffer rows may set it from their read goroutine, see MarkFirstRowReceived
	firstRowReceivedAtNano atomic.Int64
	lastCheckpointSet      bool
	firstRowSet            bool
}

type CdcCheckpoint struct {
	Text string
	ID   int64
}

func NewCDCStream[T Items](channelBuffer int) *CDCStream[T] {
	return &CDCStream[T]{
		records:            make(chan Record[T], channelBuffer),
		SchemaDeltas:       make([]*protos.TableSchemaDelta, 0),
		emptySignal:        make(chan struct{}),
		lastCheckpointID:   0,
		lastCheckpointText: "",
		lastCheckpointSet:  false,
	}
}

func (r *CDCStream[T]) UpdateLatestCheckpointID(val int64) {
	r.lastCheckpointID = max(r.lastCheckpointID, val)
}

func (r *CDCStream[T]) UpdateLatestCheckpointText(val string) {
	r.lastCheckpointText = val
}

func (r *CDCStream[T]) GetLastCheckpoint() CdcCheckpoint {
	if !r.lastCheckpointSet {
		panic("last checkpoint not set, stream is still active")
	}
	return CdcCheckpoint{ID: r.lastCheckpointID, Text: r.lastCheckpointText}
}

func (r *CDCStream[T]) AddRecord(ctx context.Context, record Record[T]) error {
	if !r.firstRowSet {
		switch record.(type) {
		// a DDL record must go through sync and normalize like a row, even in a batch with no rows
		case *InsertRecord[T], *UpdateRecord[T], *DeleteRecord[T], *DDLRecord[T]:
			r.firstRowSet = true
			r.MarkFirstRowReceived(time.Now()) // no-op if the source already marked it at read time
			r.firstRowCommitTime = record.GetCommitTime().UTC()
			r.markEmptySignalReady()
		}
	}

	// hot-path optimization: avoid setting up logger/ticker unless channel is actually full
	select {
	case r.records <- record:
		return nil
	default:
	}

	logger := internal.LoggerFromCtx(ctx)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case r.records <- record:
			return nil
		case <-ticker.C:
			logger.Warn("waiting on adding record to stream", slog.String("dstTableName", record.GetDestinationTableName()))
		case <-ctx.Done():
			logger.Warn("context cancelled while adding record to stream", slog.String("dstTableName", record.GetDestinationTableName()))
			return ctx.Err()
		}
	}
}

// MarkFirstRowReceived records when the first row was read from the source. Sources that buffer
// rows before calling AddRecord (e.g. MongoDB's parallel decode) call it at read time, so destination
// lag doesn't miss time spent in the buffer. Only the first call takes effect.
func (r *CDCStream[T]) MarkFirstRowReceived(t time.Time) {
	r.firstRowReceivedAtNano.CompareAndSwap(0, t.UnixNano())
}

func (r *CDCStream[T]) WaitAndCheckEmpty() bool {
	<-r.emptySignal
	return !r.firstRowSet
}

func (r *CDCStream[T]) Close() {
	if !r.lastCheckpointSet {
		r.lastCheckpointSet = true
		close(r.records)
		r.markEmptySignalReady()
	}
}

func (r *CDCStream[T]) GetRecords() <-chan Record[T] {
	return r.records
}

func (r *CDCStream[T]) ChannelLen() int {
	return len(r.records)
}

func (r *CDCStream[T]) AddSchemaDelta(
	tableNameMapping map[string]SourceTableMapping,
	delta *protos.TableSchemaDelta,
) {
	r.SchemaDeltas = append(r.SchemaDeltas, delta)
}

func (r *CDCStream[T]) NeedsNormalize() bool {
	return r.firstRowSet
}

// FirstRowTimes returns the received/commit timestamps of the batch's first row event.
// ok is false if the batch had no row events (e.g. schema-delta-only batch).
func (r *CDCStream[T]) FirstRowTimes() (time.Time, time.Time, bool) {
	return time.Unix(0, r.firstRowReceivedAtNano.Load()).UTC(), r.firstRowCommitTime, r.firstRowSet
}

func (r *CDCStream[T]) markEmptySignalReady() {
	select {
	case <-r.emptySignal:
	default:
		close(r.emptySignal)
	}
}
