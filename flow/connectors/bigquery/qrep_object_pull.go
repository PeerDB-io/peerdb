package connbigquery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/storage"
	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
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

// PullQRepObjects pulls QRep objects from GCS based on the provided configuration and partition information.
// It streams the objects to the provided QObjectStream and returns the total number of rows and bytes processed.
// Total number of rows is not known at this time. It will be calculated during sync with an info back from ClickHouse.
func (c *BigQueryConnector) PullQRepObjects(
	ctx context.Context,
	_ shared.CatalogPool,
	_ *otel_metrics.OtelManager,
	config *protos.QRepConfig,
	_ protos.DBType,
	partition *protos.QRepPartition,
	stream *model.QObjectStream,
) (int64, int64, error) {
	stream.SetFormat(model.QObjectStreamBigQueryExportParquetFormat)

	schema, err := c.getQRepSchema(ctx, config)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get QRep schema: %w", err)
	}
	stream.SetSchema(schema)

	if partition == nil || partition.Range == nil {
		return 0, 0, fmt.Errorf("partition and partition range must be provided")
	}

	objectRange := partition.Range.GetObjectIdRange()
	if objectRange == nil {
		return 0, 0, fmt.Errorf("invalid partition range")
	}

	stagingPath, err := parseGCSPath(config.StagingPath)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to parse staging path %s: %w", config.StagingPath, err)
	}
	tablePath := stagingPath.JoinPath(config.WatermarkTable)
	bucketName := tablePath.Bucket()
	prefix := tablePath.QueryPrefix()

	bucket := c.storageClient.Bucket(bucketName)

	headerProvider := NewGCSHeaderProvider(c, bucketName, prefix)
	stream.SetHeaderProvider(headerProvider)

	var totalBytes int64

	processObject := func(attrs *storage.ObjectAttrs) error {
		if err := stream.Send(ctx, &model.Object{
			URL:  fmt.Sprintf("https://storage.googleapis.com/%s/%s", bucketName, url.PathEscape(attrs.Name)),
			Size: attrs.Size,
		}); err != nil {
			return fmt.Errorf("failed to send object to stream: %w", err)
		}

		totalBytes += attrs.Size
		return nil
	}

	startOffset := objectRange.Start
	endOffset := objectRange.End
	if endOffset == startOffset {
		// If startOffset and endOffset are the same,
		// we can assume it's the last partition,
		// and it consists of one object only.

		attrs, err := bucket.Object(startOffset).Attrs(ctx)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to get object attrs for bucket %s with prefix %s and object %s: %w",
				bucketName, prefix, startOffset, err)
		}
		if err := processObject(attrs); err != nil {
			return 0, totalBytes, err
		}
		c.logger.Info("finished pulling single downloadable object",
			slog.String("bucket", bucketName),
			slog.String("prefix", prefix),
			slog.Int64("totalBytes", totalBytes))
		return 0, totalBytes, nil
	}

	// Partition ranges are inclusive on both ends, but GCS EndOffset is exclusive.
	// We must explicitly fetch endOffSet below.
	it := bucket.Objects(ctx, &storage.Query{
		Prefix:      prefix,
		Delimiter:   "/", // to avoid listing "folders"
		StartOffset: objectRange.Start,
		EndOffset:   objectRange.End,
	})

	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			c.logger.Debug("finished listing objects in bucket",
				slog.String("bucket", bucketName),
				slog.String("prefix", prefix),
				slog.Int64("totalBytes", totalBytes))
			break
		}
		if err != nil {
			return 0, 0, fmt.Errorf("failed to list objects in bucket %s with prefix %s: %w", bucketName, prefix, err)
		}

		if attrs.Name == "" {
			// ObjectIterator may return empty Name for prefixes if Delimiter is set.
			// We have to skip those. See: https://cloud.google.com/storage/docs/listing-objects#code-samples
			continue
		}

		if err := processObject(attrs); err != nil {
			return 0, totalBytes, err
		}
	}

	endAttrs, err := bucket.Object(endOffset).Attrs(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get end object attrs for bucket %s with prefix %s and object %s: %w",
			bucketName, prefix, endOffset, err)
	}
	if err := processObject(endAttrs); err != nil {
		return 0, totalBytes, err
	}

	c.logger.Info("finished pulling downloadable objects",
		slog.String("bucket", bucketName),
		slog.String("prefix", prefix),
		slog.Int64("totalBytes", totalBytes))

	return 0, totalBytes, nil
}

func (c *BigQueryConnector) GetQRepPartitions(
	ctx context.Context,
	config *protos.QRepConfig,
	last *protos.QRepPartition,
) ([]*protos.QRepPartition, error) {
	dsTable, err := c.convertToDatasetTable(config.WatermarkTable)
	if err != nil {
		return nil, fmt.Errorf("failed to parse table identifier %s: %w", config.WatermarkTable, err)
	}

	tableRef := c.client.DatasetInProject(c.projectID, dsTable.dataset).Table(dsTable.table)
	metadata, err := tableRef.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table metadata for %s.%s: %w", dsTable.dataset, dsTable.table, err)
	}

	totalRows := int64(metadata.NumRows)
	numRowsPerPartition := int64(config.NumRowsPerPartition)

	adjustedPartitions := shared.AdjustNumPartitions(totalRows, numRowsPerPartition)

	c.logger.Info("[bigquery] partition details",
		slog.Int64("totalRows", totalRows),
		slog.Int64("desiredNumRowsPerPartition", numRowsPerPartition),
		slog.Int64("adjustedNumPartitions", adjustedPartitions.AdjustedNumPartitions),
		slog.Int64("adjustedNumRowsPerPartition", adjustedPartitions.AdjustedNumRowsPerPartition))

	stagingPath, err := parseGCSPath(config.StagingPath)
	if err != nil {
		return nil, fmt.Errorf("failed to parse staging path %s: %w", config.StagingPath, err)
	}

	tablePath := stagingPath.JoinPath(config.WatermarkTable)
	bucketName := tablePath.Bucket()
	prefix := tablePath.QueryPrefix()

	bucket := c.storageClient.Bucket(bucketName)

	var startOffset string
	if last.Range != nil {
		objectRange := last.Range.GetObjectIdRange()
		if objectRange == nil {
			return nil, fmt.Errorf("invalid partition range type: %T", last.Range.Range)
		}
		startOffset = objectRange.Start
	}

	it := bucket.Objects(ctx, &storage.Query{
		Prefix:      prefix,
		Delimiter:   "/", // to avoid listing "folders"
		StartOffset: startOffset,
	})

	var partitions []*protos.QRepPartition
	var currentPartition *protos.QRepPartition
	var currentPartitionTotalSize uint64

	var projectedMaximumPartitionSize uint64
	var projectedPartitionSizeCalculated bool

	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to list objects in bucket %s with prefix %s: %w", bucketName, prefix, err)
		}

		if attrs.Name == "" {
			// ObjectIterator may return empty Name for prefixes if Delimiter is set.
			// We have to skip those. See: https://cloud.google.com/storage/docs/listing-objects#code-samples
			continue
		}

		// we only want the first object after the start offset
		if attrs.Name == startOffset {
			continue
		}

		if !projectedPartitionSizeCalculated {
			rowSize := parquetObjectAverageRowSize(ctx, c.logger, bucket.Object(attrs.Name))
			projectedMaximumPartitionSize = uint64(adjustedPartitions.AdjustedNumRowsPerPartition) * rowSize
			projectedPartitionSizeCalculated = true

			c.logger.Info(
				"[bigquery] estimated parquet object average row size",
				slog.Uint64("size", projectedMaximumPartitionSize),
			)
		}

		if currentPartition == nil {
			currentPartition = &protos.QRepPartition{
				PartitionId: uuid.NewString(),
				Range: &protos.PartitionRange{
					Range: &protos.PartitionRange_ObjectIdRange{
						ObjectIdRange: &protos.ObjectIdPartitionRange{
							Start: attrs.Name,
							End:   attrs.Name,
						},
					},
				},
			}
			currentPartitionTotalSize = 0
		}

		currentPartitionTotalSize += uint64(attrs.Size)
		currentPartition.Range.GetObjectIdRange().End = attrs.Name

		if currentPartitionTotalSize >= projectedMaximumPartitionSize {
			partitions = append(partitions, currentPartition)
			currentPartition = nil
			currentPartitionTotalSize = 0
		}
	}

	if currentPartition != nil {
		partitions = append(partitions, currentPartition)
	}

	return partitions, nil
}

func (c *BigQueryConnector) getQRepSchema(ctx context.Context, config *protos.QRepConfig) (types.QRecordSchema, error) {
	dsTable, err := c.convertToDatasetTable(config.WatermarkTable)
	if err != nil {
		return types.QRecordSchema{}, fmt.Errorf("failed to parse table identifier %s: %w", config.WatermarkTable, err)
	}

	tableRef := c.client.DatasetInProject(c.projectID, dsTable.dataset).Table(dsTable.table)
	metadata, err := tableRef.Metadata(ctx)
	if err != nil {
		return types.QRecordSchema{}, fmt.Errorf("failed to get table metadata for %s.%s: %w", dsTable.dataset, dsTable.table, err)
	}

	return bigQuerySchemaToQRecordSchema(metadata.Schema)
}

func bigQuerySchemaToQRecordSchema(schema bigquery.Schema) (types.QRecordSchema, error) {
	fields := make([]types.QField, 0, len(schema))

	for _, field := range schema {
		qField := BigQueryFieldToQField(field)
		if qField.Type == types.QValueKindInvalid {
			return types.QRecordSchema{}, fmt.Errorf("unsupported BigQuery field type: %s for field %s", field.Type, field.Name)
		}

		fields = append(fields, qField)
	}

	return types.NewQRecordSchema(fields), nil
}

func (c *BigQueryConnector) ExportTxSnapshot(
	ctx context.Context,
	flowName string,
	// just newly added tables!
	tableMappings []*protos.TableMapping,
	_ map[string]string,
) (*protos.ExportTxSnapshotOutput, any, error) {
	cfg, err := internal.FetchConfigFromDB(ctx, c.catalogPool, flowName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to fetch flow config from db: %w", err)
	}

	_ = c.LogFlowInfo(ctx, flowName, "Starting snapshot BigQuery export to GCS staging bucket")

	// Make the staging path unique per-run so it can be cleaned up asynchronously on resync.
	activityInfo := activity.GetInfo(ctx)
	basePath, err := parseGCSPath(cfg.SnapshotStagingPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse snapshot staging path %q: %w", cfg.SnapshotStagingPath, err)
	}
	runSnapshotStagingPath := basePath.JoinPath(activityInfo.WorkflowExecution.RunID).String()
	c.logger.Info("Run snapshot staging path", slog.String("path", runSnapshotStagingPath))

	// Use the activity's mappings rather than the catalog config: during a table
	// addition, the catalog still contains the mirror's pre-addition table list.
	if len(tableMappings) == 0 {
		tableMappings = cfg.TableMappings
	}

	if cfg.GetBigqueryCdcConfig() != nil {
		// CDC mirrors run ExportTxSnapshot ONLY for table additions
		// Export each table up to the point its CDC cursor starts from, matching SetupReplication's handoff.
		checkpointByTable, err := c.ensureTableAdditionCheckpoints(ctx, flowName, cfg, tableMappings)
		if err != nil {
			return nil, nil, err
		}
		queryMode := cfg.GetBigqueryCdcConfig().GetReplicationMethod() == protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY
		err = c.runTableExports(ctx, flowName, tableMappings, func(tm *protos.TableMapping) (string, error) {
			checkpoint := checkpointByTable[tm.SourceTableIdentifier]
			if queryMode {
				return c.bigQueryExportQueryStatement(
					ctx, tm.SourceTableIdentifier, tm.QueryCdcWatermarkColumn, runSnapshotStagingPath, checkpoint)
			}
			return c.bigQueryExportQueryStatement(
				ctx, tm.SourceTableIdentifier, "", runSnapshotStagingPath, eventsSnapshotTimeForCheckpoint(checkpoint))
		})
		if err != nil {
			return nil, nil, err
		}
	} else {
		// This branch covers snapshot only mirrors
		// snapshotTime (T) anchors every table's export below via FOR SYSTEM_TIME AS OF, so all
		// tables are read as of the same consistent point in time.
		snapshotTime, err := c.currentBigQueryTimestamp(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get current BigQuery timestamp for snapshot: %w", err)
		}
		if err := c.exportTablesAsOf(ctx, flowName, tableMappings, runSnapshotStagingPath, snapshotTime); err != nil {
			return nil, nil, err
		}
	}

	return &protos.ExportTxSnapshotOutput{SnapshotStagingPath: runSnapshotStagingPath}, runSnapshotStagingPath, nil
}

func (c *BigQueryConnector) exportTablesAsOf(
	ctx context.Context,
	flowName string,
	tableMappings []*protos.TableMapping,
	stagingPath string,
	snapshotTime time.Time,
) error {
	return c.runTableExports(ctx, flowName, tableMappings, func(tm *protos.TableMapping) (string, error) {
		return c.bigQueryExportQueryStatement(ctx, tm.SourceTableIdentifier, "", stagingPath, snapshotTime)
	})
}

func (c *BigQueryConnector) runTableExports(
	ctx context.Context,
	flowName string,
	tableMappings []*protos.TableMapping,
	buildExportSQL func(tm *protos.TableMapping) (string, error),
) error {
	jobs := make(map[string]*bigquery.Job, len(tableMappings))
	for _, tm := range tableMappings {
		exportSQL, err := buildExportSQL(tm)
		if err != nil {
			return fmt.Errorf("failed to build export SQL for table %s: %w", tm.SourceTableIdentifier, err)
		}

		q := c.client.Query(exportSQL)
		job, err := q.Run(ctx)
		if err != nil {
			if apiErr, ok := errors.AsType[*googleapi.Error](err); ok {
				if apiErr.Code == 403 {
					_ = c.LogFlowInfo(ctx, flowName, fmt.Sprintf(
						"Permission denied error when starting export job for table %s: %s",
						tm.SourceTableIdentifier,
						apiErr.Message,
					))
				}
			}

			return fmt.Errorf("failed to start export job for table %s: %w", tm.SourceTableIdentifier, exceptions.NewBigQueryError(err))
		}
		jobs[tm.SourceTableIdentifier] = job
	}
	for sourceTableIdentifier, job := range jobs {
		if status, err := job.Wait(ctx); err != nil {
			return fmt.Errorf("error waiting for export job to complete: %w", exceptions.NewBigQueryError(err))
		} else if err := status.Err(); err != nil {
			return fmt.Errorf("export job completed with error: %w", exceptions.NewBigQueryError(err))
		}

		_ = c.LogFlowInfo(ctx, flowName, "Exported snapshot data to GCS for table "+sourceTableIdentifier)
	}
	return nil
}

// maxWatermarkValue returns the current maximum value of watermarkColumn on
// sourceTableIdentifier, or the current BigQuery-clock time if the table has no
// rows -- there is nothing to snapshot, so CDC just starts capturing from now.
func (c *BigQueryConnector) maxWatermarkValue(
	ctx context.Context, sourceTableIdentifier, watermarkColumn string,
) (time.Time, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to parse table identifier %s: %w", sourceTableIdentifier, err)
	}

	it, err := c.client.Query(fmt.Sprintf("SELECT MAX(TIMESTAMP(%s)) AS wm FROM %s",
		quotedIdentifier(watermarkColumn), dsTable.stringQuoted())).Read(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to query max watermark for table %s: %w", sourceTableIdentifier,
			exceptions.NewBigQueryError(err))
	}
	var row struct {
		Wm bigquery.NullTimestamp `bigquery:"wm"`
	}
	if err := it.Next(&row); err != nil {
		return time.Time{}, fmt.Errorf("failed to read max watermark for table %s: %w", sourceTableIdentifier,
			exceptions.NewBigQueryError(err))
	}
	if !row.Wm.Valid {
		return c.currentBigQueryTimestamp(ctx)
	}
	return row.Wm.Timestamp, nil
}

// currentBigQueryTimestamp queries BigQuery's own clock (rather than local wall-clock) so the
// returned timestamp is consistent with BigQuery's FOR SYSTEM_TIME AS OF time-travel semantics.
func (c *BigQueryConnector) currentBigQueryTimestamp(ctx context.Context) (time.Time, error) {
	it, err := c.client.Query("SELECT CURRENT_TIMESTAMP() AS ts").Read(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to query current BigQuery timestamp: %w", exceptions.NewBigQueryError(err))
	}
	var row struct {
		Ts time.Time `bigquery:"ts"`
	}
	if err := it.Next(&row); err != nil {
		return time.Time{}, fmt.Errorf("failed to read current BigQuery timestamp: %w", exceptions.NewBigQueryError(err))
	}
	return row.Ts, nil
}

// bigQueryExportQueryStatement builds the EXPORT DATA SQL statement for exporting data from BigQuery to GCS in Parquet format.
// BigQuery SDK does not support query_statement overrides for export jobs.
// Parquet export does not support JSON columns, so we need to cast them.
// Therefore, we build a custom EXPORT DATA statement with the necessary casting.
// See: https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/export-statements#syntax
func (c *BigQueryConnector) bigQueryExportQueryStatement(
	ctx context.Context,
	sourceTableIdentifier, watermarkColumn, snapshotStagingPath string,
	bound time.Time,
) (string, error) {
	dsTable, err := c.convertToDatasetTable(sourceTableIdentifier)
	if err != nil {
		return "", fmt.Errorf("failed to parse table identifier %s: %w", sourceTableIdentifier, err)
	}

	tableRef := c.client.DatasetInProject(c.projectID, dsTable.dataset).Table(dsTable.table)
	metadata, err := tableRef.Metadata(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to get table metadata for %s: %w", sourceTableIdentifier, err)
	}

	return buildBigQueryExportSQL(dsTable, metadata.Schema, snapshotStagingPath, sourceTableIdentifier, bound, watermarkColumn), nil
}

// buildBigQueryExportSQL builds the EXPORT DATA SQL string. With watermarkColumn
// empty, tables are read consistently as of bound via FOR SYSTEM_TIME AS OF
// (EVENTS mode's shared BigQuery-clock snapshot). With watermarkColumn set
// (BIGQUERY_REPLICATION_METHOD_QUERY), tables are instead filtered to
// watermarkColumn <= bound, matching that table's own watermark progress.
func buildBigQueryExportSQL(
	dsTable datasetTable,
	schema bigquery.Schema,
	snapshotStagingPath, sourceTableIdentifier string,
	bound time.Time,
	watermarkColumn string,
) string {
	columnSelects := make([]string, 0, len(schema))
	for _, field := range schema {
		quotedName := quotedIdentifier(field.Name)
		columnSelect := quotedName
		switch {
		case field.Type == bigquery.JSONFieldType:
			// Parquet has no JSON type. A repeated JSON column becomes one JSON array string, as in CDC.
			columnSelect = fmt.Sprintf("TO_JSON_STRING(%s) AS %s", quotedName, quotedName)
		case field.Repeated:
			if elementSelect := bigQueryExportValueSQL(field, "e"); elementSelect != "e" {
				columnSelect = fmt.Sprintf("ARRAY(SELECT %s FROM UNNEST(%s) AS e WITH OFFSET AS o ORDER BY o) AS %s",
					elementSelect, quotedName, quotedName)
			}
		default:
			if valueSelect := bigQueryExportValueSQL(field, quotedName); valueSelect != quotedName {
				columnSelect = valueSelect + " AS " + quotedName
			}
		}
		columnSelects = append(columnSelects, columnSelect)
	}

	uri := fmt.Sprintf("%s/%s/*.parquet", snapshotStagingPath, url.PathEscape(sourceTableIdentifier))
	boundLiteral := bound.UTC().Format("2006-01-02 15:04:05.999999")

	from := fmt.Sprintf("%s FOR SYSTEM_TIME AS OF TIMESTAMP('%s UTC')", dsTable.stringQuoted(), boundLiteral)
	if watermarkColumn != "" {
		from = fmt.Sprintf("%s WHERE TIMESTAMP(%s) <= TIMESTAMP('%s UTC')",
			dsTable.stringQuoted(), quotedIdentifier(watermarkColumn), boundLiteral)
	}

	return fmt.Sprintf(
		"EXPORT DATA OPTIONS(uri='%s', format='PARQUET', compression='GZIP', overwrite=true) AS SELECT %s FROM %s",
		uri,
		strings.Join(columnSelects, ", "),
		from,
	)
}

// bigQueryExportValueSQL returns the SQL that exports one non-JSON value of field so it
// lands in ClickHouse as qvalueFromBigQueryValue converts it on the CDC path, or value
// itself when Parquet already carries it that way. For a repeated field it is applied
// to each element.
func bigQueryExportValueSQL(field *bigquery.FieldSchema, value string) string {
	switch field.Type {
	case bigquery.GeographyFieldType:
		return fmt.Sprintf("ST_AsText(%s)", value)
	case bigquery.DateTimeFieldType:
		// DATETIME's Parquet representation may not be compatible with ClickHouse;
		// as TIMESTAMP (UTC) the wall-clock reading is preserved.
		return fmt.Sprintf("CAST(%s AS TIMESTAMP)", value)
	case bigquery.IntervalFieldType:
		// Parquet export rejects INTERVAL. CAST pads the fraction to 3 or 6 digits;
		// IntervalValue.String trims it.
		return fmt.Sprintf(`REGEXP_REPLACE(CAST(%s AS STRING), r'(\.[0-9]*[1-9])0+$', r'\1')`, value)
	case bigquery.BytesFieldType:
		if field.Repeated {
			return fmt.Sprintf("TO_BASE64(%s)", value)
		}
	case bigquery.RecordFieldType:
		// Otherwise ClickHouse reads the Parquet group as a Tuple and casts it to unnamed
		// tuple text like ('a',1). TO_JSON_STRING returns 'null' for NULL, hence the IF;
		// array elements are never NULL.
		if field.Repeated {
			return fmt.Sprintf("TO_JSON_STRING(%s)", value)
		}
		return fmt.Sprintf("IF(%s IS NULL, NULL, TO_JSON_STRING(%s))", value, value)
	case bigquery.RangeFieldType:
		// Rebuilds bigQueryRangeString's text: CAST(... AS STRING) formats DATETIME and
		// TIMESTAMP bounds differently.
		boundFormat := "CAST(%[1]s AS STRING)"
		if field.RangeElementType != nil {
			switch field.RangeElementType.Type {
			case bigquery.DateTimeFieldType:
				// bigquery.CivilDateTimeString: six fractional digits, omitted when zero.
				boundFormat = "FORMAT_DATETIME(IF(EXTRACT(MICROSECOND FROM %[1]s) = 0, '%%F %%T', '%%F %%H:%%M:%%E6S'), %[1]s)"
			case bigquery.TimestampFieldType:
				// %E*S drops trailing fractional zeros, like Go's .999999.
				boundFormat = "CONCAT(FORMAT_TIMESTAMP('%%F %%H:%%M:%%E*S', %[1]s, 'UTC'), ' UTC')"
			}
		}
		bound := func(fn string) string {
			return fmt.Sprintf("IFNULL("+boundFormat+", 'UNBOUNDED')", fn+"("+value+")")
		}
		return fmt.Sprintf("IF(%s IS NULL, NULL, CONCAT('[', %s, ', ', %s, ')'))",
			value, bound("RANGE_START"), bound("RANGE_END"))
	}
	return value
}

func (c *BigQueryConnector) FinishExport(v any) error {
	if v == nil {
		return nil
	}

	sv, ok := v.(string)
	if !ok || sv == "" {
		c.logger.Info("no staging path to cleanup")
		return nil
	}

	ctx := context.Background()
	stagingPath, err := parseGCSPath(sv)
	if err != nil {
		return fmt.Errorf("failed to parse staging path %s: %w", sv, err)
	}

	bucketName := stagingPath.Bucket()
	prefix := stagingPath.QueryPrefix()

	c.logger.Info("cleaning up GCS staging path after export",
		slog.String("bucket", bucketName),
		slog.String("prefix", prefix))

	bucket := c.storageClient.Bucket(bucketName)
	it := bucket.Objects(ctx, &storage.Query{Prefix: prefix})

	deletedCount := 0
	failedCount := 0
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to list objects in GCS bucket %s with prefix %s: %w", bucketName, prefix, err)
		}

		obj := bucket.Object(attrs.Name)
		if err := obj.Delete(ctx); err != nil {
			c.logger.Warn("failed to delete GCS object",
				slog.String("object", attrs.Name),
				slog.Any("error", err))
			// Continue with other objects even if one fails
			failedCount++
		} else {
			deletedCount++
		}
	}

	if failedCount > 0 {
		return fmt.Errorf("failed to delete %d objects in GCS bucket %s with prefix %s", failedCount, bucketName, prefix)
	}

	c.logger.Info("GCS cleanup completed after export",
		slog.Int("deletedObjects", deletedCount))

	return nil
}

// SetupReplication is BigQuery's equivalent of capturing a starting replication position
// (like MySQL's GTID/file-position capture): it has no replication slot to open, so it just
// captures a BigQuery-clock timestamp T -- or, in QUERY replication mode, each table's own
// max(watermark_column) -- and uses it as that table's initial CDC checkpoint. Unlike
// MySQL/Postgres, BigQuery's initial load can't query the live table at pull time - QRep
// pulls read pre-exported Parquet from GCS - so when the mirror wants an initial load
// (req.DoInitialSnapshot), this also runs that export as of the same bound, the same way
// ExportTxSnapshot does for pure snapshot-only flows.
func (c *BigQueryConnector) SetupReplication(
	ctx context.Context,
	catalogPool shared.CatalogPool,
	req *protos.SetupReplicationInput,
) (model.SetupReplicationResult, error) {
	cfg, err := internal.FetchConfigFromDB(ctx, catalogPool, req.FlowJobName)
	if err != nil {
		return model.SetupReplicationResult{}, fmt.Errorf("failed to fetch flow config from db: %w", err)
	}

	var checkpointByTable map[string]time.Time
	if cfg.GetBigqueryCdcConfig().GetReplicationMethod() == protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY {
		checkpointByTable, err = c.setupQueryModeReplication(ctx, req, cfg)
	} else {
		checkpointByTable, err = c.setupEventsModeReplication(ctx, req, cfg)
	}
	if err != nil {
		return model.SetupReplicationResult{}, err
	}

	if cfg.GetBigqueryCdcConfig() != nil {
		for sourceTableIdentifier, checkpoint := range checkpointByTable {
			if err := c.InitializeQueryCDCReplicationState(
				ctx, req.FlowJobName, sourceTableIdentifier, model.EncodeQueryCDCCursor(checkpoint),
			); err != nil {
				return model.SetupReplicationResult{}, fmt.Errorf(
					"failed to initialize CDC checkpoint for table %s: %w", sourceTableIdentifier, err)
			}
		}
	}

	return model.SetupReplicationResult{}, nil
}

// APPENDS()/CHANGES()'s start_timestamp is inclusive (see cdc.go's pollWindow doc), but a
// FOR SYSTEM_TIME AS OF snapshot already includes rows committed exactly at snapshotTime,
// so the first CDC checkpoint is one microsecond (TIMESTAMP's finest granularity) past it.
func eventsCheckpointAfterSnapshot(snapshotTime time.Time) time.Time {
	return snapshotTime.Add(time.Microsecond)
}

// eventsSnapshotTimeForCheckpoint is the inverse of eventsCheckpointAfterSnapshot: given a
// stored CDC checkpoint, it returns the FOR SYSTEM_TIME AS OF time the snapshot export must
// use so the snapshot ends exactly where CDC starts.
func eventsSnapshotTimeForCheckpoint(checkpoint time.Time) time.Time {
	return checkpoint.Add(-time.Microsecond)
}

// setupEventsModeReplication captures a single BigQuery-clock timestamp T, exports the
// initial snapshot as of T (EXPORT DATA ... FOR SYSTEM_TIME AS OF T), and returns T
// (nudged past the snapshot) as every table's initial CDC checkpoint.
func (c *BigQueryConnector) setupEventsModeReplication(
	ctx context.Context,
	req *protos.SetupReplicationInput,
	cfg *protos.FlowConnectionConfigsCore,
) (map[string]time.Time, error) {
	snapshotTime, err := c.currentBigQueryTimestamp(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get current BigQuery timestamp: %w", err)
	}

	if req.DoInitialSnapshot {
		_ = c.LogFlowInfo(ctx, req.FlowJobName, "Starting initial-load BigQuery export to GCS staging bucket")
		if err := c.exportTablesAsOf(ctx, req.FlowJobName, cfg.TableMappings, cfg.SnapshotStagingPath, snapshotTime); err != nil {
			return nil, err
		}
	}

	checkpointTime := eventsCheckpointAfterSnapshot(snapshotTime)
	checkpointByTable := make(map[string]time.Time, len(cfg.TableMappings))
	for _, tableMapping := range cfg.TableMappings {
		checkpointByTable[tableMapping.SourceTableIdentifier] = checkpointTime
	}
	return checkpointByTable, nil
}

// setupQueryModeReplication fetches max(watermark_column) for each table and returns those
// as each table's initial CDC checkpoint, exporting the initial snapshot filtered to
// watermark_column <= that same bound so CDC's first poll (watermark_column > checkpoint)
// picks up exactly where the snapshot left off.
func (c *BigQueryConnector) setupQueryModeReplication(
	ctx context.Context,
	req *protos.SetupReplicationInput,
	cfg *protos.FlowConnectionConfigsCore,
) (map[string]time.Time, error) {
	checkpointByTable := make(map[string]time.Time, len(cfg.TableMappings))
	for _, tableMapping := range cfg.TableMappings {
		watermark, err := c.maxWatermarkValue(ctx, tableMapping.SourceTableIdentifier, tableMapping.QueryCdcWatermarkColumn)
		if err != nil {
			return nil, fmt.Errorf("failed to get max watermark for table %s: %w", tableMapping.SourceTableIdentifier, err)
		}
		checkpointByTable[tableMapping.SourceTableIdentifier] = watermark
	}

	if req.DoInitialSnapshot {
		_ = c.LogFlowInfo(ctx, req.FlowJobName, "Starting initial-load BigQuery export to GCS staging bucket")
		err := c.runTableExports(ctx, req.FlowJobName, cfg.TableMappings, func(tm *protos.TableMapping) (string, error) {
			return c.bigQueryExportQueryStatement(
				ctx, tm.SourceTableIdentifier, tm.QueryCdcWatermarkColumn, cfg.SnapshotStagingPath, checkpointByTable[tm.SourceTableIdentifier])
		})
		if err != nil {
			return nil, err
		}
	}

	return checkpointByTable, nil
}

// AddTablesToReplication seeds the query-based CDC cursors of tables added to a running
// mirror, as SetupReplication does at mirror creation. ExportTxSnapshot later bounds the
// added tables' snapshot by these cursors, so the snapshot and CDC split at the same point.
// Tables added without an initial load start CDC from them directly.
func (c *BigQueryConnector) AddTablesToReplication(ctx context.Context, req *protos.AddTablesToReplicationInput) error {
	if req == nil || len(req.AdditionalTables) == 0 {
		return nil
	}
	cfg, err := internal.FetchConfigFromDB(ctx, c.catalogPool, req.FlowJobName)
	if err != nil {
		return fmt.Errorf("failed to fetch flow config from db: %w", err)
	}
	if cfg.GetBigqueryCdcConfig() == nil {
		return nil
	}
	_, err = c.ensureTableAdditionCheckpoints(ctx, req.FlowJobName, cfg, req.AdditionalTables)
	return err
}

// ensureTableAdditionCheckpoints returns each table's stored CDC cursor, first seeding
// the tables that have none. Stored cursors are never recomputed, so retries and
// ExportTxSnapshot all see the cursor CDC will actually start from.
func (c *BigQueryConnector) ensureTableAdditionCheckpoints(
	ctx context.Context, flowName string, cfg *protos.FlowConnectionConfigsCore, tableMappings []*protos.TableMapping,
) (map[string]time.Time, error) {
	queryMode := cfg.GetBigqueryCdcConfig().GetReplicationMethod() == protos.BigQueryReplicationMethod_BIGQUERY_REPLICATION_METHOD_QUERY
	var eventsCheckpoint time.Time // shared by all tables seeded in this call

	checkpointByTable := make(map[string]time.Time, len(tableMappings))
	for _, tm := range tableMappings {
		checkpoint, err := c.storedCDCCheckpoint(ctx, flowName, tm.SourceTableIdentifier)
		if err != nil {
			return nil, err
		}
		if checkpoint.IsZero() {
			if queryMode {
				checkpoint, err = c.maxWatermarkValue(ctx, tm.SourceTableIdentifier, tm.QueryCdcWatermarkColumn)
				if err != nil {
					return nil, fmt.Errorf("failed to get max watermark for table %s: %w", tm.SourceTableIdentifier, err)
				}
			} else {
				if eventsCheckpoint.IsZero() {
					snapshotTime, err := c.currentBigQueryTimestamp(ctx)
					if err != nil {
						return nil, fmt.Errorf("failed to get current BigQuery timestamp: %w", err)
					}
					eventsCheckpoint = eventsCheckpointAfterSnapshot(snapshotTime)
				}
				checkpoint = eventsCheckpoint
			}
			if err := c.InitializeQueryCDCReplicationState(
				ctx, flowName, tm.SourceTableIdentifier, model.EncodeQueryCDCCursor(checkpoint),
			); err != nil {
				return nil, fmt.Errorf("failed to initialize CDC checkpoint for table %s: %w", tm.SourceTableIdentifier, err)
			}
			// read back: InitializeQueryCDCReplicationState keeps a cursor that is already set
			if checkpoint, err = c.storedCDCCheckpoint(ctx, flowName, tm.SourceTableIdentifier); err != nil {
				return nil, err
			}
		}
		checkpointByTable[tm.SourceTableIdentifier] = checkpoint
	}
	return checkpointByTable, nil
}

func (c *BigQueryConnector) storedCDCCheckpoint(ctx context.Context, flowName string, sourceTableIdentifier string) (time.Time, error) {
	state, err := c.GetQueryCDCReplicationState(ctx, flowName, sourceTableIdentifier)
	if err != nil {
		return time.Time{}, err
	}
	return model.DecodeQueryCDCCursor(state.CursorText)
}
