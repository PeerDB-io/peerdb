package connbigquery

import (
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestBuildBigQueryExportSQL(t *testing.T) {
	tests := []struct {
		name                  string
		dsTable               datasetTable
		schema                bigquery.Schema
		snapshotStagingPath   string
		sourceTableIdentifier string
		snapshotTime          time.Time
		watermarkColumn       string
		expected              string
	}{
		{
			name:    "basic",
			dsTable: datasetTable{dataset: "my_dataset", table: "my_table"},
			schema: bigquery.Schema{
				{Name: "id", Type: bigquery.IntegerFieldType},
				{Name: "name", Type: bigquery.StringFieldType},
			},
			snapshotStagingPath:   "gs://bucket/prefix",
			sourceTableIdentifier: "my_dataset.my_table",
			snapshotTime:          time.Date(2026, 8, 14, 12, 34, 56, 789000000, time.UTC),
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/prefix/my_dataset.my_table/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS SELECT `id`, `name` FROM `my_dataset`.`my_table` " +
				"FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 12:34:56.789 UTC')",
		},
		{
			name:                  "non-UTC snapshot time is converted to UTC",
			dsTable:               datasetTable{dataset: "ds", table: "tbl"},
			schema:                bigquery.Schema{{Name: "id", Type: bigquery.IntegerFieldType}},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 10, 0, 0, 0, time.FixedZone("UTC-5", -5*60*60)), // == 2026-08-14 15:00:00 UTC
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT `id` FROM `ds`.`tbl` FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 15:00:00 UTC')",
		},
		{
			name:                  "no fractional seconds are dropped from the literal",
			dsTable:               datasetTable{dataset: "ds", table: "tbl"},
			schema:                bigquery.Schema{{Name: "id", Type: bigquery.IntegerFieldType}},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 0, 0, 0, 0, time.UTC),
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT `id` FROM `ds`.`tbl` FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 00:00:00 UTC')",
		},
		{
			name:    "JSON, Geography, and DateTime columns are cast for Parquet export",
			dsTable: datasetTable{dataset: "ds", table: "tbl"},
			schema: bigquery.Schema{
				{Name: "plain", Type: bigquery.StringFieldType},
				{Name: "payload", Type: bigquery.JSONFieldType},
				{Name: "geo", Type: bigquery.GeographyFieldType},
				{Name: "ts", Type: bigquery.DateTimeFieldType},
			},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT `plain`, TO_JSON_STRING(`payload`) AS `payload`, ST_AsText(`geo`) AS `geo`, " +
				"CAST(`ts` AS TIMESTAMP) AS `ts` FROM `ds`.`tbl` FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 12:00:00 UTC')",
		},
		{
			name:    "RECORD columns are encoded as JSON strings",
			dsTable: datasetTable{dataset: "ds", table: "tbl"},
			schema: bigquery.Schema{
				{Name: "rec", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{
					{Name: "b", Type: bigquery.StringFieldType},
				}},
				{Name: "recs", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
					{Name: "b", Type: bigquery.StringFieldType},
				}},
			},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT IF(`rec` IS NULL, NULL, TO_JSON_STRING(`rec`)) AS `rec`, " +
				"ARRAY(SELECT TO_JSON_STRING(e) FROM UNNEST(`recs`) AS e WITH OFFSET AS o ORDER BY o) AS `recs` " +
				"FROM `ds`.`tbl` FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 12:00:00 UTC')",
		},
		{
			name:    "array elements, INTERVAL and RANGE are converted like CDC",
			dsTable: datasetTable{dataset: "ds", table: "tbl"},
			schema: bigquery.Schema{
				{Name: "dts", Type: bigquery.DateTimeFieldType, Repeated: true},
				{Name: "geos", Type: bigquery.GeographyFieldType, Repeated: true},
				{Name: "raw", Type: bigquery.BytesFieldType},
				{Name: "raws", Type: bigquery.BytesFieldType, Repeated: true},
				{Name: "ints", Type: bigquery.IntegerFieldType, Repeated: true},
				{Name: "iv", Type: bigquery.IntervalFieldType},
				{Name: "rd", Type: bigquery.RangeFieldType, RangeElementType: &bigquery.RangeElementType{Type: bigquery.DateFieldType}},
				{Name: "rdt", Type: bigquery.RangeFieldType, RangeElementType: &bigquery.RangeElementType{Type: bigquery.DateTimeFieldType}},
				{
					Name: "rts", Type: bigquery.RangeFieldType, Repeated: true,
					RangeElementType: &bigquery.RangeElementType{Type: bigquery.TimestampFieldType},
				},
			},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT ARRAY(SELECT CAST(e AS TIMESTAMP) FROM UNNEST(`dts`) AS e WITH OFFSET AS o ORDER BY o) AS `dts`, " +
				"ARRAY(SELECT ST_AsText(e) FROM UNNEST(`geos`) AS e WITH OFFSET AS o ORDER BY o) AS `geos`, " +
				"`raw`, " +
				"ARRAY(SELECT TO_BASE64(e) FROM UNNEST(`raws`) AS e WITH OFFSET AS o ORDER BY o) AS `raws`, " +
				"`ints`, " +
				`REGEXP_REPLACE(CAST(` + "`iv`" + ` AS STRING), r'(\.[0-9]*[1-9])0+$', r'\1') AS ` + "`iv`, " +
				"IF(`rd` IS NULL, NULL, CONCAT('[', IFNULL(CAST(RANGE_START(`rd`) AS STRING), 'UNBOUNDED'), ', ', " +
				"IFNULL(CAST(RANGE_END(`rd`) AS STRING), 'UNBOUNDED'), ')')) AS `rd`, " +
				"IF(`rdt` IS NULL, NULL, CONCAT('[', IFNULL(FORMAT_DATETIME(IF(EXTRACT(MICROSECOND FROM RANGE_START(`rdt`)) = 0, " +
				"'%F %T', '%F %H:%M:%E6S'), RANGE_START(`rdt`)), 'UNBOUNDED'), ', ', " +
				"IFNULL(FORMAT_DATETIME(IF(EXTRACT(MICROSECOND FROM RANGE_END(`rdt`)) = 0, " +
				"'%F %T', '%F %H:%M:%E6S'), RANGE_END(`rdt`)), 'UNBOUNDED'), ')')) AS `rdt`, " +
				"ARRAY(SELECT IF(e IS NULL, NULL, CONCAT('[', " +
				"IFNULL(CONCAT(FORMAT_TIMESTAMP('%F %H:%M:%E*S', RANGE_START(e), 'UTC'), ' UTC'), 'UNBOUNDED'), ', ', " +
				"IFNULL(CONCAT(FORMAT_TIMESTAMP('%F %H:%M:%E*S', RANGE_END(e), 'UTC'), ' UTC'), 'UNBOUNDED'), ')')) " +
				"FROM UNNEST(`rts`) AS e WITH OFFSET AS o ORDER BY o) AS `rts` " +
				"FROM `ds`.`tbl` FOR SYSTEM_TIME AS OF TIMESTAMP('2026-08-14 12:00:00 UTC')",
		},
		{
			name:    "watermark column filters instead of FOR SYSTEM_TIME AS OF",
			dsTable: datasetTable{dataset: "ds", table: "tbl"},
			schema: bigquery.Schema{
				{Name: "id", Type: bigquery.IntegerFieldType},
				{Name: "updated_at", Type: bigquery.TimestampFieldType},
			},
			snapshotStagingPath:   "gs://bucket",
			sourceTableIdentifier: "tbl",
			snapshotTime:          time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
			watermarkColumn:       "updated_at",
			expected: "EXPORT DATA OPTIONS(uri='gs://bucket/tbl/*.parquet', format='PARQUET', " +
				"compression='GZIP', overwrite=true) AS " +
				"SELECT `id`, `updated_at` FROM `ds`.`tbl` WHERE TIMESTAMP(`updated_at`) <= TIMESTAMP('2026-08-14 12:00:00 UTC')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sql := buildBigQueryExportSQL(
				tt.dsTable, tt.schema, tt.snapshotStagingPath, tt.sourceTableIdentifier, tt.snapshotTime, tt.watermarkColumn)
			require.Equal(t, tt.expected, sql)
		})
	}
}

func TestBigQuerySchemaToQRecordSchema(t *testing.T) {
	t.Run("numeric columns carry BigQuery's implicit precision and scale", func(t *testing.T) {
		schema, err := bigQuerySchemaToQRecordSchema(bigquery.Schema{
			{Name: "num", Type: bigquery.NumericFieldType},
			{Name: "bignum", Type: bigquery.BigNumericFieldType},
			{Name: "declared", Type: bigquery.NumericFieldType, Precision: 10, Scale: 2},
			{Name: "name", Type: bigquery.StringFieldType},
		})
		require.NoError(t, err)

		byName := make(map[string]types.QField, len(schema.Fields))
		for _, field := range schema.Fields {
			byName[field.Name] = field
		}
		require.Len(t, byName, 4)

		// 0/0 would mean "unbounded numeric" downstream, widening or stringifying
		// the destination column.
		assert.Equal(t, int16(38), byName["num"].Precision)
		assert.Equal(t, int16(9), byName["num"].Scale)
		assert.Equal(t, int16(76), byName["bignum"].Precision)
		assert.Equal(t, int16(38), byName["bignum"].Scale)
		assert.Equal(t, int16(10), byName["declared"].Precision)
		assert.Equal(t, int16(2), byName["declared"].Scale)
		assert.Equal(t, int16(0), byName["name"].Precision)
		assert.Equal(t, int16(0), byName["name"].Scale)
	})

	t.Run("unsupported field type errors", func(t *testing.T) {
		_, err := bigQuerySchemaToQRecordSchema(bigquery.Schema{
			{Name: "mystery", Type: bigquery.FieldType("NOT_A_TYPE")},
		})
		require.Error(t, err)
	})
}
