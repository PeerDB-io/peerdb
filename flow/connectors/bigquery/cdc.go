package connbigquery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

const (
	pullTableProgressLogInterval = 50_000

	// How long to wait for the Storage Read workers of a finished pull to exit.
	storageReadStopTimeout = 30 * time.Second

	// Pseudo-columns APPENDS()/CHANGES() add on top of the base table's real
	// columns. These are metadata, not data columns, and must not be copied into
	// the record.
	changeTypeColumn        = "_CHANGE_TYPE"
	changeTimestampColumn   = "_CHANGE_TIMESTAMP"
	changeIsForUpdateColumn = "_CHANGE_IS_FOR_UPDATE"

	// The Storage Read API rejects query result tables containing BigQuery's
	// reserved change-stream columns. Project their values under ordinary names
	// so large APPENDS()/CHANGES() results can use Storage Read instead of the
	// paginated jobs.getQueryResults REST path.
	changeTypeColumnProjection        = "_PEERDB_BIGQUERY_CHANGE_TYPE"
	changeTimestampColumnProjection   = "_PEERDB_BIGQUERY_CHANGE_TIMESTAMP"
	changeIsForUpdateColumnProjection = "_PEERDB_BIGQUERY_CHANGE_IS_FOR_UPDATE"

	// _CHANGE_TYPE values.
	bigQueryChangeTypeInsert = "INSERT"
	bigQueryChangeTypeUpdate = "UPDATE"
	bigQueryChangeTypeDelete = "DELETE"
)

// SetupReplConn is a no-op for BigQuery. c.client is a single long-lived connection
func (c *BigQueryConnector) SetupReplConn(context.Context, map[string]string) error {
	return nil
}

// UpdateReplStateLastOffset persists the checkpoint once a batch has been confirmed
// synced to the destination.
func (c *BigQueryConnector) UpdateReplStateLastOffset(ctx context.Context, lastOffset model.CdcCheckpoint) error {
	flowName := ctx.Value(shared.FlowNameKey).(string)
	return c.SetLastOffset(ctx, flowName, lastOffset)
}

// PullFlowCleanup is a no-op. BigQuery has no server-side replication resource
// analogous to a Postgres replication slot/publication for this method to drop.
func (c *BigQueryConnector) PullFlowCleanup(context.Context, string) error {
	return nil
}

// EnsurePullability is a no-op. ValidateMirrorSource (source.go), run at
// mirror-creation time.
func (c *BigQueryConnector) EnsurePullability(
	context.Context, *protos.EnsurePullabilityBatchInput,
) (*protos.EnsurePullabilityBatchOutput, error) {
	return nil, nil
}

func pullQueryWindows(
	start, upper, safeUpper time.Time,
	maxQueryWindow time.Duration,
	pull func(time.Time, time.Time) (int64, time.Time, error),
) (int64, time.Time, error) {
	queryStart := start
	queryUpper := upper
	for {
		bytesProcessed, nextCursor, err := pull(queryStart, queryUpper)
		if err != nil || nextCursor.After(queryStart) {
			return bytesProcessed, nextCursor, err
		}
		if !queryUpper.Before(safeUpper) {
			// No watermark was seen anywhere in (start, safeUpper]. Keep the
			// original max-seen cursor so a later backfill into that range can
			// still be discovered.
			return bytesProcessed, start, nil
		}

		// The current window was empty. Search the next non-overlapping window,
		// keeping every individual BigQuery job bounded by maxQueryWindow.
		queryStart = queryUpper
		queryUpper = queryStart.Add(maxQueryWindow)
		if safeUpper.Before(queryUpper) {
			queryUpper = safeUpper
		}
	}
}

func (c *BigQueryConnector) CurrentSourceTime(ctx context.Context) (time.Time, error) {
	return c.currentBigQueryTimestamp(ctx)
}

// PullTableRecords implements connectors.QueryCDCPullConnector. It pulls a
// single source table's due window, reusing the same window/dispatch logic
// PullRecords uses across all its tables, scoped to just req.SourceTableIdentifier.
func (c *BigQueryConnector) PullTableRecords(
	ctx context.Context,
	catalogPool shared.CatalogPool,
	otelManager *otel_metrics.OtelManager,
	req *model.PullTableRecordsRequest,
) (model.PullTableRecordsResult, error) {
	logger := internal.LoggerFromCtx(ctx)
	pullStartedAt := time.Now()
	var pulledRecords int64
	var bytesProcessed int64
	defer func() {
		logger.Info("[bigquery] PullTableRecords finished",
			slog.String("table", req.SourceTableIdentifier),
			slog.Int64("records", pulledRecords),
			slog.Int64("bytes", bytesProcessed),
			slog.Int("channelLen", req.Stream.ChannelLen()),
			slog.Float64("elapsedMinutes", time.Since(pullStartedAt).Minutes()))
	}()

	cfg, err := internal.FetchConfigFromDB(ctx, catalogPool, req.FlowJobName)
	if err != nil {
		return model.PullTableRecordsResult{}, fmt.Errorf("failed to fetch flow config from db: %w", err)
	}

	var tm *protos.TableMapping
	for _, tableMapping := range cfg.TableMappings {
		if tableMapping.SourceTableIdentifier == req.SourceTableIdentifier {
			tm = tableMapping
			break
		}
	}

	// The activity waits on this signal before starting sync for this poll, so
	// a query-based source's schema - known as soon as the first row is read
	addRecord := func(addCtx context.Context, record model.Record[model.RecordItems]) error {
		err := req.Stream.AddRecord(addCtx, record)
		if err != nil {
			return err
		}
		pulledRecords++
		if pulledRecords%pullTableProgressLogInterval == 0 {
			elapsed := time.Since(pullStartedAt)
			logger.Info("[bigquery] pulled records",
				slog.String("table", req.SourceTableIdentifier),
				slog.Int64("records", pulledRecords),
				slog.Duration("elapsed", elapsed),
				slog.Float64("recordsPerSecond", float64(pulledRecords)/elapsed.Seconds()),
				slog.Int("channelLen", req.Stream.ChannelLen()))
		}
		return nil
	}

	if req.TableSchema == nil {
		return model.PullTableRecordsResult{}, fmt.Errorf("no table schema mapping found for destination table %s", req.SourceTableMapping.Name)
	}
	columns := pullColumnNames(req.TableSchema, req.SourceTableMapping.Exclude)

	nextCursor := req.EndTime
	if cfg.GetBigqueryCdcConfig().GetReplicationMethod() == protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY {
		bytesProcessed, nextCursor, err = pullQueryWindows(
			req.StartTime, req.EndTime, req.SafeEndTime, req.QueryCDCMaxQueryWindow,
			func(queryStart, queryUpper time.Time) (int64, time.Time, error) {
				return c.pullTableQuery(ctx, tm.QueryCdcWatermarkColumn,
					req.SourceTableIdentifier, req.SourceTableMapping.Name, columns, queryStart, queryUpper, addRecord)
			},
		)
	} else if tm.BigqueryCdcEventsFunction == protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_CHANGES {
		bytesProcessed, err = c.pullTableChanges(ctx, req.SourceTableIdentifier,
			req.SourceTableMapping.Name, columns, req.StartTime, req.EndTime, addRecord)
	} else if tm.BigqueryCdcEventsFunction == protos.BigqueryCdcEventsFunction_BIGQUERY_CDC_EVENTS_FUNCTION_APPENDS {
		bytesProcessed, err = c.pullTableAppends(ctx, req.SourceTableIdentifier,
			req.SourceTableMapping.Name, columns, req.StartTime, req.EndTime, addRecord)
	} else {
		// unreachable, but just in case throw an error instead of silently returning an empty result
		return model.PullTableRecordsResult{}, fmt.Errorf("unsupported BigQuery CDC events function: %v", tm.BigqueryCdcEventsFunction)
	}
	if err != nil {
		return model.PullTableRecordsResult{}, err
	}

	return model.PullTableRecordsResult{
		NextCursor:     model.EncodeQueryCDCCursor(nextCursor),
		BytesProcessed: bytesProcessed,
	}, nil
}

// pullTableAppends runs SELECT <columns> FROM APPENDS(TABLE <table>, @start, @end) for one
// source table over [start, end), converting and pushing each row via addRecord.
// Returns the HTTP response bytes BigQuery transferred for this table's query,
// including pagination fetches (see withByteCounter).
func (c *BigQueryConnector) pullTableAppends(
	ctx context.Context,
	sourceTableIdentifier string,
	destinationTableName string,
	columns []string,
	start, end time.Time,
	addRecord func(context.Context, model.Record[model.RecordItems]) error,
) (int64, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return 0, fmt.Errorf("failed to parse table identifier %s: %w", sourceTableIdentifier, err)
	}

	var bytesTransferred atomic.Int64
	it, stop, err := c.runPullQuery(withByteCounter(ctx, &bytesTransferred), sourceTableIdentifier, columns, nil,
		start, end, func(cols []string) string {
			return buildEventsPullQuery("APPENDS", dsTable.stringQuoted(), cols)
		})
	if err != nil {
		return 0, fmt.Errorf("failed to run APPENDS query for table %s: %w", sourceTableIdentifier, err)
	}
	defer stop()

	var qfields []types.QField
	var changeCols bigQueryChangeColumns
	for {
		var row []bigquery.Value
		if err := it.Next(&row); err != nil {
			if errors.Is(err, iterator.Done) {
				return bytesTransferred.Load(), nil
			}
			return 0, fmt.Errorf("failed to read APPENDS row for table %s: %w", sourceTableIdentifier, exceptions.NewBigQueryError(err))
		}

		// it.Schema is only guaranteed populated after the first Next() call
		if qfields == nil {
			qfields = make([]types.QField, len(it.Schema))
			for i, field := range it.Schema {
				qfields[i] = BigQueryFieldToQField(field)
			}
			changeCols = locateBigQueryChangeColumns(it.Schema)
		}

		// _CHANGE_TIMESTAMP is APPENDS()'s own commit-time signal for the row;
		// used as this record's CommitTimeNano. Falls back to the poll window's
		// start if, unexpectedly, the column isn't present.
		commitTimeNano := start.UnixNano()
		if changeCols.changeTimestamp >= 0 {
			if ts, ok := row[changeCols.changeTimestamp].(time.Time); ok {
				commitTimeNano = ts.UnixNano()
			}
		}

		items, err := bigQueryRowToRecordItems(it.Schema, qfields, row)
		if err != nil {
			return 0, fmt.Errorf("failed to convert row for table %s: %w", sourceTableIdentifier, err)
		}

		if err := addRecord(ctx, &model.InsertRecord[model.RecordItems]{
			BaseRecord:           model.BaseRecord{CommitTimeNano: commitTimeNano},
			Items:                items,
			SourceTableName:      sourceTableIdentifier,
			DestinationTableName: destinationTableName,
		}); err != nil {
			return 0, err
		}
	}
}

// bigQueryChangePseudoColumns are the metadata columns APPENDS()/CHANGES() add on top
// of the base table's real columns -- never copied into the record.
var bigQueryChangePseudoColumns = map[string]struct{}{
	changeTypeColumnProjection:        {},
	changeTimestampColumnProjection:   {},
	changeIsForUpdateColumnProjection: {},
}

// buildEventsPullQuery aliases BigQuery's reserved columns for Storage Read, e.g.:
// SELECT `id`, CONCAT(`_CHANGE_TYPE`, ”) AS `_PEERDB_BIGQUERY_CHANGE_TYPE`,
// TIMESTAMP_MICROS(UNIX_MICROS(`_CHANGE_TIMESTAMP`)) AS `_PEERDB_BIGQUERY_CHANGE_TIMESTAMP`
// FROM APPENDS(TABLE `ds`.`tbl`, @start, @end)
func buildEventsPullQuery(fn string, dsTable string, columns []string) string {
	projection := quotedColumnList(columns)
	if projection != "" {
		projection += ", "
	}
	projection += fmt.Sprintf(
		"CONCAT(%s, '') AS %s, TIMESTAMP_MICROS(UNIX_MICROS(%s)) AS %s",
		quotedIdentifier(changeTypeColumn), quotedIdentifier(changeTypeColumnProjection),
		quotedIdentifier(changeTimestampColumn), quotedIdentifier(changeTimestampColumnProjection),
	)
	if fn == "CHANGES" {
		projection += fmt.Sprintf(", IF(%s, TRUE, FALSE) AS %s",
			quotedIdentifier(changeIsForUpdateColumn),
			quotedIdentifier(changeIsForUpdateColumnProjection))
	}

	return fmt.Sprintf("SELECT %s FROM %s(TABLE %s, @start, @end)", projection, fn, dsTable)
}

// buildWatermarkPullQuery renders "SELECT col1, col2, ... FROM dsTable WHERE
// watermarkColumn > @start AND watermarkColumn <= @end". Results are
// intentionally unordered so Storage Read API can consume multiple streams in
// parallel.
func buildWatermarkPullQuery(dsTable string, watermarkColumn string, columns []string) string {
	col := quotedIdentifier(watermarkColumn)
	return fmt.Sprintf("SELECT %s FROM %s WHERE TIMESTAMP(%s) > @start AND TIMESTAMP(%s) <= @end",
		quotedColumnList(columns), dsTable, col, col)
}

// quotedColumnList renders columns as a comma-separated list of quoted identifiers.
func quotedColumnList(columns []string) string {
	quoted := make([]string, len(columns))
	for i, name := range columns {
		quoted[i] = quotedIdentifier(name)
	}
	return strings.Join(quoted, ", ")
}

// pullColumnNames returns tableSchema's column names, in schema order, minus any
// in exclude.
func pullColumnNames(tableSchema *protos.TableSchema, exclude map[string]struct{}) []string {
	columns := make([]string, 0, len(tableSchema.Columns))
	for _, col := range tableSchema.Columns {
		if _, excluded := exclude[col.Name]; excluded {
			continue
		}
		columns = append(columns, col.Name)
	}
	return columns
}

type pullQueryBuilder func(columns []string) string

// runPullQuery runs buildQuery over columns minus those known to be missing on the
// source table for the [start, end) window. The catalog column list is trusted until
// BigQuery rejects a selected column as unrecognized; then the missing set is
// (re)computed from table metadata and the query retried once. If a required column
// is missing, the query fails instead of removing it from the SELECT list.
// The caller must call the returned function once it is done with the iterator.
func (c *BigQueryConnector) runPullQuery(
	ctx context.Context, sourceTableIdentifier string, columns []string, requiredColumns []string,
	start, end time.Time,
	buildQuery pullQueryBuilder,
) (*bigquery.RowIterator, func(), error) {
	ctx, cancel := context.WithCancel(ctx)
	effective := c.knownSourceTableColumns(sourceTableIdentifier, columns)
	for attempt := 0; ; attempt++ {
		q := c.client.Query(buildQuery(effective))
		q.Parameters = []bigquery.QueryParameter{
			{Name: "start", Value: start},
			{Name: "end", Value: end},
		}

		// When client has Storage Read enabled, Query.Read decides whether to
		// consume cached REST rows or use Storage Read for the query result.
		it, err := q.Read(ctx)
		if err == nil {
			c.logger.Info("[bigquery] pull query initialized",
				slog.String("table", sourceTableIdentifier),
				slog.Bool("useStorageReadAPI", it.IsAccelerated()))
			return it, func() {
				cancel()
				// ArrowIterator fails for results read over REST, which have no workers to stop
				if arrowIterator, err := it.ArrowIterator(); err == nil {
					c.stopStorageReadWorkers(ctx, sourceTableIdentifier, arrowIterator)
				}
			}, nil
		}

		missingCol, ok := missingSourceColumn(err, effective)
		if !ok || attempt > 0 {
			cancel()
			return nil, nil, exceptions.NewBigQueryError(err)
		}
		c.logger.Warn("[bigquery] column no longer exists on source table, refreshing column list from table metadata",
			slog.String("table", sourceTableIdentifier), slog.String("column", missingCol))
		effective, err = c.refreshSourceTableColumns(ctx, sourceTableIdentifier, columns, requiredColumns)
		if err != nil {
			cancel()
			return nil, nil, err
		}
	}
}

// stopStorageReadWorkers waits for the client's Storage Read workers to exit after ctx has
// been canceled. Canceling is not enough: workers send batches to a bounded channel without
// watching ctx, so with nobody reading they block forever and keep the batches in memory.
// Discard batches until iterator.Done, which means that all workers have exited.
func (c *BigQueryConnector) stopStorageReadWorkers(
	ctx context.Context, sourceTableIdentifier string, it bigquery.ArrowIterator,
) {
	deadline := time.Now().Add(storageReadStopTimeout)
	for time.Now().Before(deadline) {
		_, err := it.Next()
		switch {
		case err == nil:
			// a discarded batch
		case errors.Is(err, iterator.Done):
			return
		case errors.Is(err, ctx.Err()):
			// nothing to discard right now, but workers can still send batches gRPC had already received
			time.Sleep(time.Millisecond)
		default:
			c.logger.Warn("[bigquery] unexpected error while stopping Storage Read workers",
				slog.String("table", sourceTableIdentifier), slog.Any("error", err))
		}
	}
	// leaking the workers is better than blocking this table's replication
	c.logger.Error("[bigquery] Storage Read workers did not exit, their memory is leaked",
		slog.String("table", sourceTableIdentifier), slog.Duration("timeout", storageReadStopTimeout))
}

func filterMissingColumns(columns []string, missing map[string]struct{}) []string {
	effective := make([]string, 0, len(columns))
	for _, col := range columns {
		if _, gone := missing[col]; !gone {
			effective = append(effective, col)
		}
	}
	return effective
}

func missingColumnsFromSchema(columns []string, schema bigquery.Schema) map[string]struct{} {
	sourceColumns := make(map[string]struct{}, len(schema))
	for _, field := range schema {
		sourceColumns[field.Name] = struct{}{}
	}
	missing := make(map[string]struct{})
	for _, column := range columns {
		if _, present := sourceColumns[column]; !present {
			missing[column] = struct{}{}
		}
	}
	return missing
}

// refreshSourceTableColumns recomputes which of columns are missing on the source
// table from its live metadata, remembers the result for the connector's lifetime,
// and returns columns minus that set. A required column missing on the source is an
// error rather than a column to drop, and is not cached, so the next poll checks the
// source again. Each source table has a single pull loop, so the mutex only guards
// the shared map, not the entry.
func (c *BigQueryConnector) refreshSourceTableColumns(
	ctx context.Context, sourceTableIdentifier string, columns []string, requiredColumns []string,
) ([]string, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch source schema for table %s: %w", sourceTableIdentifier, err)
	}
	projectID := dsTable.project
	if projectID == "" {
		projectID = c.projectID
	}
	metadata, err := c.client.DatasetInProject(projectID, dsTable.dataset).Table(dsTable.table).Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch source schema for table %s: %w",
			sourceTableIdentifier, exceptions.NewBigQueryError(err))
	}

	for column := range missingColumnsFromSchema(requiredColumns, metadata.Schema) {
		return nil, exceptions.NewBigQueryWatermarkColumnMissingError(
			fmt.Errorf("watermark column %q not found in source table schema", column), sourceTableIdentifier, column)
	}

	missing := missingColumnsFromSchema(columns, metadata.Schema)
	c.missingSourceColumnsMu.Lock()
	c.missingSourceColumns[sourceTableIdentifier] = missing
	c.missingSourceColumnsMu.Unlock()
	effective := filterMissingColumns(columns, missing)
	c.logger.Warn("[bigquery] source table schema changed, selecting only columns that still exist on source",
		slog.String("table", sourceTableIdentifier),
		slog.Any("missingColumns", slices.Sorted(maps.Keys(missing))),
		slog.Int("selectedColumns", len(effective)))
	return effective, nil
}

// knownSourceTableColumns returns columns minus those already known to be missing on the source table.
func (c *BigQueryConnector) knownSourceTableColumns(sourceTableIdentifier string, columns []string) []string {
	c.missingSourceColumnsMu.Lock()
	missing := c.missingSourceColumns[sourceTableIdentifier]
	c.missingSourceColumnsMu.Unlock()
	return filterMissingColumns(columns, missing)
}

// Matches BigQuery's error for a SELECT list column that doesn't exist on the source.
// Verified against live BigQuery error messages.
var bqUnrecognizedNameRe = regexp.MustCompile("Unrecognized name: (?:`([^`]+)`|([^\\s;]+))")

// missingSourceColumn returns the column named in err's "unrecognized name" error, if
// it's one of candidates. Returns "", false otherwise.
func missingSourceColumn(err error, candidates []string) (string, bool) {
	apiErr, ok := errors.AsType[*googleapi.Error](err)
	if !ok || apiErr.Code != 400 {
		return "", false
	}
	match := bqUnrecognizedNameRe.FindStringSubmatch(apiErr.Message)
	if match == nil {
		return "", false
	}
	// match[1] is the backtick-quoted form, match[2] the bare one; exactly one is set.
	col := match[1]
	if col == "" {
		col = match[2]
	}
	if !slices.Contains(candidates, col) {
		return "", false
	}
	return col, true
}

func bigQueryRowToRecordItems(
	schema bigquery.Schema, qfields []types.QField, row []bigquery.Value,
) (model.RecordItems, error) {
	items := model.NewRecordItems(len(row))
	for i, field := range schema {
		if _, isPseudo := bigQueryChangePseudoColumns[field.Name]; isPseudo {
			continue
		}

		qval, err := qvalueFromBigQueryValue(qfields[i], row[i], field)
		if err != nil {
			return model.RecordItems{}, fmt.Errorf("failed to convert column %s: %w", field.Name, err)
		}
		items.AddColumn(field.Name, qval)
	}
	return items, nil
}

type bigQueryChangeColumns struct {
	changeType      int
	changeTimestamp int
	isForUpdate     int
}

func locateBigQueryChangeColumns(schema bigquery.Schema) bigQueryChangeColumns {
	cols := bigQueryChangeColumns{changeType: -1, changeTimestamp: -1, isForUpdate: -1}
	for i, field := range schema {
		switch field.Name {
		case changeTypeColumnProjection:
			cols.changeType = i
		case changeTimestampColumnProjection:
			cols.changeTimestamp = i
		case changeIsForUpdateColumnProjection:
			cols.isForUpdate = i
		}
	}
	return cols
}

// pullTableChanges streams CHANGES() for one table over [start, end) and passes each
// change to addRecord. Storage Read processes the unordered results in parallel.
// _CHANGE_TIMESTAMP becomes the destination version used to order changes.
//
// BigQuery emits an update as two rows with the same _CHANGE_TIMESTAMP: a DELETE
// row with _CHANGE_IS_FOR_UPDATE=true and the old values, and an UPDATE row with
// _CHANGE_IS_FOR_UPDATE=false and the new values. We discard the DELETE row regardless
// of row order because model.UpdateRecord does not use OldItems.
//
// It returns the HTTP response bytes BigQuery transferred.
func (c *BigQueryConnector) pullTableChanges(
	ctx context.Context,
	sourceTableIdentifier string,
	destinationTableName string,
	columns []string,
	start, end time.Time,
	addRecord func(context.Context, model.Record[model.RecordItems]) error,
) (int64, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return 0, fmt.Errorf("failed to parse table identifier %s: %w", sourceTableIdentifier, err)
	}

	var bytesTransferred atomic.Int64
	it, stop, err := c.runPullQuery(withByteCounter(ctx, &bytesTransferred), sourceTableIdentifier, columns, nil,
		start, end, func(cols []string) string {
			return buildEventsPullQuery("CHANGES", dsTable.stringQuoted(), cols)
		})
	if err != nil {
		return 0, fmt.Errorf("failed to run CHANGES query for table %s: %w", sourceTableIdentifier, err)
	}
	defer stop()

	var qfields []types.QField
	var changeCols bigQueryChangeColumns
	for {
		var row []bigquery.Value
		if err := it.Next(&row); err != nil {
			if errors.Is(err, iterator.Done) {
				return bytesTransferred.Load(), nil
			}
			return 0, fmt.Errorf("failed to read CHANGES row for table %s: %w", sourceTableIdentifier, exceptions.NewBigQueryError(err))
		}

		// it.Schema is only guaranteed populated after the first Next() call
		if qfields == nil {
			qfields = make([]types.QField, len(it.Schema))
			for i, field := range it.Schema {
				qfields[i] = BigQueryFieldToQField(field)
			}
			changeCols = locateBigQueryChangeColumns(it.Schema)
		}

		var changeType string
		if changeCols.changeType >= 0 {
			changeType, _ = row[changeCols.changeType].(string)
		}
		var isForUpdate bool
		if changeCols.isForUpdate >= 0 {
			isForUpdate, _ = row[changeCols.isForUpdate].(bool)
		}
		if changeType == bigQueryChangeTypeDelete && isForUpdate {
			continue
		}

		// _CHANGE_TIMESTAMP is CHANGES()'s own commit-time signal for the row; used
		// as this record's CommitTimeNano. Falls back to the poll window's start if,
		// unexpectedly, the column isn't present.
		commitTimeNano := start.UnixNano()
		if changeCols.changeTimestamp >= 0 {
			if ts, ok := row[changeCols.changeTimestamp].(time.Time); ok {
				commitTimeNano = ts.UnixNano()
			}
		}

		items, err := bigQueryRowToRecordItems(it.Schema, qfields, row)
		if err != nil {
			return 0, fmt.Errorf("failed to convert row for table %s: %w", sourceTableIdentifier, err)
		}

		baseRecord := model.BaseRecord{CommitTimeNano: commitTimeNano}
		var record model.Record[model.RecordItems]
		switch changeType {
		case bigQueryChangeTypeInsert:
			record = &model.InsertRecord[model.RecordItems]{
				BaseRecord: baseRecord, Items: items,
				SourceTableName:      sourceTableIdentifier,
				DestinationTableName: destinationTableName,
			}
		case bigQueryChangeTypeUpdate:
			record = &model.UpdateRecord[model.RecordItems]{
				BaseRecord: baseRecord, NewItems: items,
				SourceTableName:      sourceTableIdentifier,
				DestinationTableName: destinationTableName,
			}
		case bigQueryChangeTypeDelete:
			// bigQueryChangeTypeDelete, not flagged for update: a genuine delete
			record = &model.DeleteRecord[model.RecordItems]{
				BaseRecord: baseRecord, Items: items,
				SourceTableName:      sourceTableIdentifier,
				DestinationTableName: destinationTableName,
			}
		default:
			return 0, fmt.Errorf("unexpected _CHANGE_TYPE %q for table %s", changeType, sourceTableIdentifier)
		}
		if err := addRecord(ctx, record); err != nil {
			return 0, err
		}
	}
}

// pullTableQuery runs SELECT <columns> FROM <table> WHERE watermarkColumn > @start AND
// watermarkColumn <= @end for one source table. Results are intentionally
// unordered so Storage Read API can consume multiple streams in parallel.
// Returns the HTTP response body bytes consumed by BigQuery for this table's
// query and max seen watermark column value
func (c *BigQueryConnector) pullTableQuery(
	ctx context.Context,
	watermarkColumn string,
	sourceTableIdentifier string,
	destinationTableName string,
	columns []string,
	start, end time.Time,
	addRecord func(context.Context, model.Record[model.RecordItems]) error,
) (int64, time.Time, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("failed to parse table identifier %s: %w", sourceTableIdentifier, err)
	}

	var bytesTransferred atomic.Int64
	it, stop, err := c.runPullQuery(withByteCounter(ctx, &bytesTransferred), sourceTableIdentifier, columns, []string{watermarkColumn},
		start, end, func(cols []string) string {
			return buildWatermarkPullQuery(dsTable.stringQuoted(), watermarkColumn, cols)
		})
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("failed to run watermark query for table %s: %w", sourceTableIdentifier, err)
	}
	defer stop()

	maxSeenWatermarkColumnValue := start
	var qfields []types.QField
	watermarkColIdx := -1
	for {
		var row []bigquery.Value
		if err := it.Next(&row); err != nil {
			if errors.Is(err, iterator.Done) {
				return bytesTransferred.Load(), maxSeenWatermarkColumnValue, nil
			}
			return 0, time.Time{}, fmt.Errorf("failed to read row for table %s: %w", sourceTableIdentifier, exceptions.NewBigQueryError(err))
		}

		// it.Schema is only guaranteed populated after the first Next() call
		if qfields == nil {
			qfields = make([]types.QField, len(it.Schema))
			for i, field := range it.Schema {
				qfields[i] = BigQueryFieldToQField(field)
			}
			watermarkColIdx = slices.IndexFunc(it.Schema, func(field *bigquery.FieldSchema) bool {
				return field.Name == watermarkColumn
			})
		}

		// The watermark column is this row's own commit-time signal, used as
		// CommitTimeNano. Falls back to the poll window's start if, unexpectedly, the
		// column isn't present.
		commitTimeNano := start.UnixNano()
		if watermarkColIdx >= 0 {
			if v, ok := row[watermarkColIdx].(time.Time); ok {
				commitTimeNano = v.UnixNano()
				if v.After(maxSeenWatermarkColumnValue) {
					maxSeenWatermarkColumnValue = v
				}
			}
		}

		items, err := bigQueryRowToRecordItems(it.Schema, qfields, row)
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("failed to convert row for table %s: %w", sourceTableIdentifier, err)
		}

		if err := addRecord(ctx, &model.InsertRecord[model.RecordItems]{
			BaseRecord:           model.BaseRecord{CommitTimeNano: commitTimeNano},
			Items:                items,
			SourceTableName:      sourceTableIdentifier,
			DestinationTableName: destinationTableName,
		}); err != nil {
			return 0, time.Time{}, err
		}
	}
}
