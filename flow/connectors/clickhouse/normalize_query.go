package connclickhouse

import (
	"context"
	"fmt"
	"slices"
	"strings"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/internal/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/model/qvalue"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type NormalizeQueryGenerator struct {
	env                             map[string]string
	flags                           []string
	tableNameSchemaMapping          map[string]*protos.TableSchema
	chVersion                       *chproto.Version
	Query                           string
	TableName                       string
	rawTableName                    string
	isDeletedColName                string
	tableMappings                   []*protos.TableMapping
	lastNormBatchID                 int64
	endBatchID                      int64
	enablePrimaryUpdate             bool
	sourceSchemaAsDestinationColumn bool
	cluster                         bool
	version                         uint32
	sourceType                      protos.DBType
}

// NewTableNormalizeQuery constructs a TableNormalizeQuery with required fields.
func NewNormalizeQueryGenerator(
	tableName string,
	tableNameSchemaMapping map[string]*protos.TableSchema,
	tableMappings []*protos.TableMapping,
	endBatchID int64,
	lastNormBatchID int64,
	enablePrimaryUpdate bool,
	sourceSchemaAsDestinationColumn bool,
	env map[string]string,
	rawTableName string,
	chVersion *chproto.Version,
	cluster bool,
	configuredSoftDeleteColName string,
	version uint32,
	flags []string,
	sourceType protos.DBType,
) *NormalizeQueryGenerator {
	isDeletedColumn := defaultIsDeletedColName
	if configuredSoftDeleteColName != "" {
		isDeletedColumn = configuredSoftDeleteColName
	}
	return &NormalizeQueryGenerator{
		TableName:                       tableName,
		tableNameSchemaMapping:          tableNameSchemaMapping,
		tableMappings:                   tableMappings,
		endBatchID:                      endBatchID,
		lastNormBatchID:                 lastNormBatchID,
		enablePrimaryUpdate:             enablePrimaryUpdate,
		sourceSchemaAsDestinationColumn: sourceSchemaAsDestinationColumn,
		env:                             env,
		rawTableName:                    rawTableName,
		chVersion:                       chVersion,
		cluster:                         cluster,
		isDeletedColName:                isDeletedColumn,
		version:                         version,
		flags:                           flags,
		sourceType:                      sourceType,
	}
}

// clampDates bounds a Date32 SQL expression to PeerDB's supported range,
// matching the Go-side clamp applied during initial load (processGeneralTime).
// On ClickHouse < 26.7 parseDateTime64BestEffort* already clamps, making this
// a no-op; on >= 26.7 the parse passes out-of-range values through.
func clampDates(dateExpr string) string {
	lowerBounded := fmt.Sprintf("greatest(toDate32('%d-01-01'), %s)", qvalue.ClickHouseMinYear, dateExpr)
	upperAndLowerBounded := fmt.Sprintf("least(toDate32('%d-12-31'), %s)", qvalue.ClickHouseMaxYear, lowerBounded)
	// isNull guard is required: greatest/least ignore NULL arguments on
	// current ClickHouse, which would otherwise turn NULL dates into the bound.
	return fmt.Sprintf("if(isNull(%s), NULL, %s)", dateExpr, upperAndLowerBounded)
}

var (
	minBound    = fmt.Sprintf("toDateTime64('%d-01-01 00:00:00',6,'UTC')", qvalue.ClickHouseMinYear)
	maxBound    = fmt.Sprintf("toDateTime64('%d-12-31 23:59:59.999999',6,'UTC')", qvalue.ClickHouseMaxYear)
	maxDayStart = fmt.Sprintf("toDateTime64('%d-12-31 00:00:00',6,'UTC')", qvalue.ClickHouseMaxYear)
)

// clampTimestamps bounds a DateTime64(6) SQL expression to PeerDB's supported
// range, matching the Go-side clamp applied during initial load
// (processGeneralTime): out-of-range values move to the boundary date with
// time-of-day preserved. On ClickHouse < 26.7 parseDateTime64BestEffort*
// already clamps, making this a no-op; on >= 26.7 the parse passes
// out-of-range values through.
func clampTimestamps(timestampExpr string) string {
	// Time-of-day is rebuilt from epoch microseconds instead of calendar
	// functions which misbehave on out-of-range inputs.
	timeOfDay := fmt.Sprintf("positiveModulo(toUnixTimestamp64Micro(%s), toInt64(86400000000))", timestampExpr)
	return fmt.Sprintf("multiIf(isNull(%s), NULL, %s < %s, addMicroseconds(%s, %s), %s > %s, addMicroseconds(%s, %s), %s)",
		timestampExpr,
		timestampExpr, minBound, minBound, timeOfDay,
		timestampExpr, maxBound, maxDayStart, timeOfDay,
		timestampExpr)
}

func (t *NormalizeQueryGenerator) BuildQuery(ctx context.Context) (string, error) {
	selectQuery := strings.Builder{}
	selectQuery.WriteString("SELECT ")

	colSelector := strings.Builder{}
	colSelector.WriteByte('(')

	schema := t.tableNameSchemaMapping[t.TableName]

	tableMapping := findTableMappingByDestination(t.tableMappings, t.TableName)

	var escapedSourceSchemaSelectorFragment string
	if t.sourceSchemaAsDestinationColumn {
		escapedSourceSchemaSelectorFragment = fmt.Sprintf("JSONExtractString(_peerdb_data, %s) AS %s,",
			peerdb_clickhouse.QuoteLiteral(sourceSchemaColName),
			peerdb_clickhouse.QuoteIdentifier(sourceSchemaColName))
	}

	projection := strings.Builder{}
	projectionUpdate := strings.Builder{}

	for _, column := range schema.Columns {
		colName := column.Name
		colType := types.QValueKind(column.Type)
		colSetting := findColumnSetting(colName, tableMapping.GetColumns())
		dstColName := resolveDestinationColumnName(colName, tableMapping.GetColumns())

		fmt.Fprintf(&colSelector, "%s,", peerdb_clickhouse.QuoteIdentifier(dstColName))
		clickHouseType, err := resolveClickHouseColumnType(
			ctx, column, colSetting, schema.NullableEnabled, t.env, t.chVersion, t.flags, t.version, t.sourceType,
		)
		if err != nil {
			return "", fmt.Errorf("error while converting column type to clickhouse type: %w", err)
		}
		clickHouseType = qvalue.ConvertJSONTypeToUppercase(clickHouseType)

		var binaryFormat internal.BinaryFormat
		if colType == types.QValueKindBytes {
			binaryFormat, err = internal.PeerDBBinaryFormat(ctx, t.env)
			if err != nil {
				return "", err
			}
		}
		time64Supported := slices.Contains(t.flags, shared.Flag_ClickHouseTime64Enabled)
		quotedColName := peerdb_clickhouse.QuoteLiteral(colName)

		extract := func(source string) string {
			jsonString := fmt.Sprintf("JSONExtractString(%s, %s)", source, quotedColName)
			switch clickHouseType {
			case "Time64(6)", "Nullable(Time64(6))":
				return fmt.Sprintf("toTime64OrNull(%s, 6)", jsonString)
			case "Date32", "Nullable(Date32)":
				return clampDates(fmt.Sprintf("toDate32(parseDateTime64BestEffortOrNull(%s,6,'UTC'))", jsonString))
			case "DateTime64(6)", "Nullable(DateTime64(6))":
				// Handle legacy path where TIME is stored as DateTime64 (before Time64 support)
				if colType == types.QValueKindTime || colType == types.QValueKindTimeTZ {
					return extendedTimeToDateTime(jsonString, time64Supported)
				}
				return clampTimestamps(fmt.Sprintf("parseDateTime64BestEffortOrNull(%s,6,'UTC')", jsonString))
			case "Array(DateTime64(6))", "Array(Nullable(DateTime64(6)))", "Nullable(Array(DateTime64(6)))":
				element := clampTimestamps("parseDateTime64BestEffortOrNull(x,6,'UTC')")
				if colType == types.QValueKindArrayTime {
					// Array-of-TIME shares ClickHouse's Array(DateTime64(6)) representation with
					// Array-of-TIMESTAMP, so it needs the same extended-time parsing as the
					// scalar TIME case above, not the timestamp best-effort parser.
					element = extendedTimeToDateTime("x", time64Supported)
				}
				return fmt.Sprintf("arrayMap(x -> %s,JSONExtract(%s,%s,'Array(String)'))", element, source, quotedColName)
			case "JSON":
				// JSONExtractString yields '' both for a SQL NULL and for a missing field, and casting '' with
				// ::JSON raises; every other type lands as its zero value on NULL, so write {} instead.
				return fmt.Sprintf("CAST(ifNull(nullIf(%s, ''), '{}'), 'JSON')", jsonString)
			case "Array(JSON)", "Array(Nullable(JSON))":
				// Arrays of JSON are stored in the raw data as a string holding the whole array.
				// Extracting the array type straight from the field would find a string and yield [].
				// A missing field or a JSON null extracts as '', so as the empty array.
				return extractJSONArray(jsonString, clickHouseType)
			case "Nullable(JSON)":
				// JSONExtractString yields '' both for a JSON null and for a missing field, and casting
				// '' (or NULL) with ::JSON raises; route those to NULL instead.
				return fmt.Sprintf("CAST(nullIf(%s, ''), 'Nullable(JSON)')", jsonString)
			}
			if colType == types.QValueKindBytes {
				switch binaryFormat {
				case internal.BinaryFormatRaw:
					return fmt.Sprintf("base64Decode(%s)", jsonString)
				case internal.BinaryFormatHex:
					return fmt.Sprintf("hex(base64Decode(%s))", jsonString)
				}
			}
			return fmt.Sprintf("JSONExtract(%s, %s, %s)", source, quotedColName, peerdb_clickhouse.QuoteLiteral(clickHouseType))
		}

		defaultExpr := destinationDefaultExpr(column, t.flags)
		// Only batches up to the one that added the column can hold rows without its key; checking
		// for the key parses the row again, so later batches skip it.
		mayLackColumn := column.AddedInBatchId != nil && t.lastNormBatchID < *column.AddedInBatchId
		project := func(source string) string {
			if defaultExpr == nil || !mayLackColumn {
				return extract(source)
			}
			// Rows synced before the column was added have no key for it. Extracting would write the
			// type's zero value, and that newer version would replace the column default on merge.
			// materialize keeps the default from being folded into a constant: on a cluster ClickHouse
			// before 26.9 sends folded Time64 constants to other shards as an unparsable number,
			// https://github.com/ClickHouse/ClickHouse/pull/95055
			return fmt.Sprintf("if(JSONHas(%s, %s), %s, CAST(materialize(%s), %s))",
				source, quotedColName, extract(source), *defaultExpr, peerdb_clickhouse.QuoteLiteral(clickHouseType))
		}

		fmt.Fprintf(&projection, "%s AS %s,", project("_peerdb_data"), peerdb_clickhouse.QuoteIdentifier(dstColName))
		if t.enablePrimaryUpdate {
			fmt.Fprintf(&projectionUpdate, "%s AS %s,", project("_peerdb_match_data"), peerdb_clickhouse.QuoteIdentifier(dstColName))
		}
	}

	if t.sourceSchemaAsDestinationColumn {
		projection.WriteString(escapedSourceSchemaSelectorFragment)
		fmt.Fprintf(&colSelector, "%s,", peerdb_clickhouse.QuoteIdentifier(sourceSchemaColName))
	}

	// add _peerdb_sign as _peerdb_record_type / 2
	fmt.Fprintf(&projection, "intDiv(_peerdb_record_type, 2) AS %s,", peerdb_clickhouse.QuoteIdentifier(t.isDeletedColName))
	fmt.Fprintf(&colSelector, "%s,", peerdb_clickhouse.QuoteIdentifier(t.isDeletedColName))

	// add _peerdb_timestamp as _peerdb_version
	fmt.Fprintf(&projection, "_peerdb_timestamp AS %s", peerdb_clickhouse.QuoteIdentifier(versionColName))
	fmt.Fprintf(&colSelector, "%s) ", peerdb_clickhouse.QuoteIdentifier(versionColName))

	selectQuery.WriteString(projection.String())
	fmt.Fprintf(&selectQuery,
		" FROM %s WHERE _peerdb_batch_id > %d AND _peerdb_batch_id <= %d AND  _peerdb_destination_table_name = %s",
		peerdb_clickhouse.QuoteIdentifier(t.rawTableName), t.lastNormBatchID, t.endBatchID, peerdb_clickhouse.QuoteLiteral(t.TableName))

	if t.enablePrimaryUpdate {
		if t.sourceSchemaAsDestinationColumn {
			projectionUpdate.WriteString(escapedSourceSchemaSelectorFragment)
		}

		// projectionUpdate generates delete on previous record, so _peerdb_record_type is filled in as 2
		fmt.Fprintf(&projectionUpdate, "1 AS %s,", peerdb_clickhouse.QuoteIdentifier(t.isDeletedColName))
		// decrement timestamp by 1 so delete is ordered before latest data,
		// could be same if deletion records were only generated when ordering updated
		fmt.Fprintf(&projectionUpdate, "_peerdb_timestamp - 1 AS %s", peerdb_clickhouse.QuoteIdentifier(versionColName))

		selectQuery.WriteString(" UNION ALL SELECT ")
		selectQuery.WriteString(projectionUpdate.String())
		fmt.Fprintf(&selectQuery,
			" FROM %s WHERE _peerdb_match_data != '' AND _peerdb_batch_id > %d AND _peerdb_batch_id <= %d"+
				" AND  _peerdb_destination_table_name = %s AND _peerdb_record_type = 1",
			peerdb_clickhouse.QuoteIdentifier(t.rawTableName),
			t.lastNormBatchID, t.endBatchID, peerdb_clickhouse.QuoteLiteral(t.TableName))
	}

	chSettings := clickhouse.NewInsertSettings(t.chVersion, t.version)
	if t.cluster {
		chSettings.Add(clickhouse.SettingParallelDistributedInsertSelect, "0")
	}
	if t.version >= shared.InternalVersion_JsonEscapeDotsInKeys {
		chSettings.Add(clickhouse.SettingJsonTypeEscapeDotsInKeys, "1")
	}
	if t.version >= shared.InternalVersion_AlwaysUseDateTime64Inference {
		chSettings.Add(clickhouse.SettingInputFormatTryInferDates, "0")
		chSettings.Add(clickhouse.SettingInputFormatTryInferDatetimes, "1")
		chSettings.Add(clickhouse.SettingInputFormatTryInferDatetimesOnlyDatetime64, "1")
	}

	insertIntoSelectQuery := fmt.Sprintf("INSERT INTO %s %s %s%s",
		peerdb_clickhouse.QuoteIdentifier(t.TableName), colSelector.String(), selectQuery.String(), chSettings.String())

	t.Query = insertIntoSelectQuery

	return t.Query, nil
}

func extendedTimeToDateTime(jsonExtractExpr string, time64Supported bool) string {
	if time64Supported {
		return fmt.Sprintf("toDateTime64(toTime64OrNull(%s, 6), 6)", jsonExtractExpr)
	}

	// Fallback to manual string parsing for older ClickHouse versions (< 25.6)
	// that don't support toTime64OrNull(). This expression parses extended time
	// format "[-]HHH:MM:SS.xxxxxx" (e.g., "123:30:00.000000", "-1:30:00.000000")
	// by splitting on ':' and '.', computing total microseconds using integer
	// arithmetic instead of toDateTime64(<fractional_second>) to avoid precision
	// loss.
	return fmt.Sprintf(`if(length(%[1]s) > 0,
		fromUnixTimestamp64Micro(
			(if(startsWith(%[1]s, '-'), -1, 1)) *
			(toInt64(splitByChar(':', if(startsWith(%[1]s, '-'), substring(%[1]s, 2), %[1]s))[1]) * 3600 * 1000000 +
			 toInt64(splitByChar(':', if(startsWith(%[1]s, '-'), substring(%[1]s, 2), %[1]s))[2]) * 60 * 1000000 +
			 toInt64(splitByChar('.', splitByChar(':', if(startsWith(%[1]s, '-'), substring(%[1]s, 2), %[1]s))[3])[1]) * 1000000 +
			 toInt64(splitByChar('.', splitByChar(':', if(startsWith(%[1]s, '-'), substring(%[1]s, 2), %[1]s))[3])[2]))
		),
		NULL)`, jsonExtractExpr)
}

// extractJSONArray parses JSON array text; for Array(JSON) it maps null elements to {}, since JSONExtract turns all-null arrays into [].
func extractJSONArray(expr string, clickHouseType string) string {
	if clickHouseType == "Array(JSON)" {
		return fmt.Sprintf("arrayMap(x -> ifNull(x, CAST('{}', 'JSON')), JSONExtract(%s, 'Array(Nullable(JSON))'))", expr)
	}
	return fmt.Sprintf("JSONExtract(%s, %s)", expr, peerdb_clickhouse.QuoteLiteral(clickHouseType))
}
