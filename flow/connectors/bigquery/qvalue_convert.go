package connbigquery

import (
	"fmt"
	"math/big"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"github.com/shopspring/decimal"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func qValueKindToBigQueryType(columnDescription *protos.FieldDescription, nullableEnabled bool) bigquery.FieldSchema {
	bqField := bigquery.FieldSchema{
		Name:     columnDescription.Name,
		Required: nullableEnabled && !columnDescription.Nullable,
	}
	switch types.QValueKind(columnDescription.Type) {
	// boolean
	case types.QValueKindBoolean:
		bqField.Type = bigquery.BooleanFieldType
	// integer types
	case types.QValueKindInt8, types.QValueKindInt16, types.QValueKindInt32, types.QValueKindInt64,
		types.QValueKindUInt8, types.QValueKindUInt16, types.QValueKindUInt32, types.QValueKindUInt64,
		types.QValueKindUint16Enum, types.QValueKindUint64Set:
		bqField.Type = bigquery.IntegerFieldType
	// decimal types
	case types.QValueKindFloat32, types.QValueKindFloat64:
		bqField.Type = bigquery.FloatFieldType
	case types.QValueKindNumeric:
		precision, scale := datatypes.GetNumericTypeForWarehouse(columnDescription.TypeModifier, datatypes.BigQueryNumericCompatibility{})
		bqField.Type = bigquery.BigNumericFieldType
		bqField.Precision = int64(precision)
		bqField.Scale = int64(scale)
	case types.QValueKindArrayNumeric:
		precision, scale := datatypes.GetNumericTypeForWarehouse(columnDescription.TypeModifier, datatypes.BigQueryNumericCompatibility{})
		bqField.Type = bigquery.BigNumericFieldType
		bqField.Precision = int64(precision)
		bqField.Scale = int64(scale)
		bqField.Repeated = true
	// string related
	case types.QValueKindString, types.QValueKindEnum:
		bqField.Type = bigquery.StringFieldType
	// json related
	case types.QValueKindJSON, types.QValueKindJSONB, types.QValueKindHStore:
		bqField.Type = bigquery.JSONFieldType
	// time related
	case types.QValueKindTimestamp, types.QValueKindTimestampTZ:
		bqField.Type = bigquery.TimestampFieldType
	case types.QValueKindDate:
		bqField.Type = bigquery.DateFieldType
	case types.QValueKindTime, types.QValueKindTimeTZ:
		bqField.Type = bigquery.TimeFieldType
	case types.QValueKindArrayTime:
		bqField.Type = bigquery.TimeFieldType
		bqField.Repeated = true
	// bytes
	case types.QValueKindBytes:
		bqField.Type = bigquery.BytesFieldType
	case types.QValueKindArrayInt16, types.QValueKindArrayInt32, types.QValueKindArrayInt64:
		bqField.Type = bigquery.IntegerFieldType
		bqField.Repeated = true
	case types.QValueKindArrayFloat32, types.QValueKindArrayFloat64:
		bqField.Type = bigquery.FloatFieldType
		bqField.Repeated = true
	case types.QValueKindArrayBoolean:
		bqField.Type = bigquery.BooleanFieldType
		bqField.Repeated = true
	case types.QValueKindArrayTimestamp, types.QValueKindArrayTimestampTZ:
		bqField.Type = bigquery.TimestampFieldType
		bqField.Repeated = true
	case types.QValueKindArrayDate:
		bqField.Type = bigquery.DateFieldType
		bqField.Repeated = true
	case types.QValueKindArrayString, types.QValueKindArrayEnum, types.QValueKindArrayInterval:
		bqField.Type = bigquery.StringFieldType
		bqField.Repeated = true
	case types.QValueKindGeography, types.QValueKindGeometry, types.QValueKindPoint:
		bqField.Type = bigquery.GeographyFieldType
	// UUID related - stored as strings
	case types.QValueKindUUID:
		bqField.Type = bigquery.StringFieldType
	case types.QValueKindArrayUUID:
		bqField.Type = bigquery.StringFieldType
		bqField.Repeated = true
	// rest will be strings
	default:
		bqField.Type = bigquery.StringFieldType
	}

	return bqField
}

// bqTypeKinds maps a bigquery.FieldType to the QValueKind used for a scalar column
// and for a REPEATED column of that type. RecordFieldType has no entry here: QValue has
// no structured-record kind, so BigQueryTypeToQValueKind handles it (and its comment) separately.
var bqTypeKinds = map[bigquery.FieldType]struct{ scalar, array types.QValueKind }{
	bigquery.StringFieldType:     {types.QValueKindString, types.QValueKindArrayString},
	bigquery.BytesFieldType:      {types.QValueKindBytes, types.QValueKindArrayString},
	bigquery.IntegerFieldType:    {types.QValueKindInt64, types.QValueKindArrayInt64},
	bigquery.FloatFieldType:      {types.QValueKindFloat64, types.QValueKindArrayFloat64},
	bigquery.BooleanFieldType:    {types.QValueKindBoolean, types.QValueKindArrayBoolean},
	bigquery.TimestampFieldType:  {types.QValueKindTimestampTZ, types.QValueKindArrayTimestampTZ},
	bigquery.DateTimeFieldType:   {types.QValueKindTimestamp, types.QValueKindArrayTimestamp},
	bigquery.DateFieldType:       {types.QValueKindDate, types.QValueKindArrayDate},
	bigquery.TimeFieldType:       {types.QValueKindTime, types.QValueKindArrayTime},
	bigquery.NumericFieldType:    {types.QValueKindNumeric, types.QValueKindArrayNumeric},
	bigquery.BigNumericFieldType: {types.QValueKindNumeric, types.QValueKindArrayNumeric},
	bigquery.GeographyFieldType:  {types.QValueKindGeography, types.QValueKindArrayString},
	bigquery.JSONFieldType:       {types.QValueKindJSON, types.QValueKindArrayJSON},
	bigquery.IntervalFieldType:   {types.QValueKindInterval, types.QValueKindArrayInterval},
	bigquery.RangeFieldType:      {types.QValueKindString, types.QValueKindArrayString},
	// currently no support for Array(JSON) in QValueKind
	bigquery.RecordFieldType: {scalar: types.QValueKindJSON, array: types.QValueKindArrayString},
}

// BigQueryTypeToQValueKind converts a bigquery.FieldType to a QValueKind
func BigQueryTypeToQValueKind(fieldSchema *bigquery.FieldSchema) types.QValueKind {
	kinds, ok := bqTypeKinds[fieldSchema.Type]
	if !ok {
		return types.QValueKindInvalid
	}
	if fieldSchema.Repeated {
		return kinds.array
	}
	return kinds.scalar
}

// numericRoundingScale fallback to default scale if precision and scale are not set.
func numericRoundingScale(qfield types.QField) (int16, error) {
	if qfield.Precision == 0 && qfield.Scale == 0 {
		switch bigquery.FieldType(qfield.OriginalType) {
		case bigquery.NumericFieldType:
			return bigquery.NumericScaleDigits, nil
		case bigquery.BigNumericFieldType:
			return bigquery.BigNumericScaleDigits, nil
		default:
			return 0, fmt.Errorf("unexpected OriginalType %q for numeric column %s, expected NUMERIC or BIGNUMERIC",
				qfield.OriginalType, qfield.Name)
		}
	}
	return qfield.Scale, nil
}

func fieldNormalizedTypeName(field *bigquery.FieldSchema) string {
	typeName := createTableCompatibleTypeName(field.Type)

	switch field.Type {
	case bigquery.StringFieldType, bigquery.BytesFieldType:
		if field.MaxLength == 0 {
			break
		}

		typeName = fmt.Sprintf("%s(%d)", typeName, field.MaxLength)
	case bigquery.NumericFieldType, bigquery.BigNumericFieldType:
		if field.Precision == 0 {
			break
		}
		if field.Scale > 0 {
			typeName = fmt.Sprintf("%s(%d,%d)", typeName, field.Precision, field.Scale)
		} else {
			typeName = fmt.Sprintf("%s(%d)", typeName, field.Precision)
		}
	}

	if field.Repeated {
		typeName = fmt.Sprintf("ARRAY<%s>", typeName)
	}

	return typeName
}

func createTableCompatibleTypeName(schemaType bigquery.FieldType) string {
	if schemaType == bigquery.FloatFieldType {
		return "FLOAT64"
	}
	if schemaType == bigquery.BooleanFieldType {
		return "BOOL"
	}
	return string(schemaType)
}

func qValueKindToBigQueryTypeString(columnDescription *protos.FieldDescription, nullEnabled bool, forMerge bool) string {
	bqTypeSchema := qValueKindToBigQueryType(columnDescription, nullEnabled)
	bqType := createTableCompatibleTypeName(bqTypeSchema.Type)
	if bqTypeSchema.Type == bigquery.BigNumericFieldType && !forMerge {
		bqType = fmt.Sprintf("BIGNUMERIC(%d,%d)", bqTypeSchema.Precision, bqTypeSchema.Scale)
	}
	if bqTypeSchema.Repeated && !forMerge {
		return "ARRAY<" + bqType + ">"
	}
	return bqType
}

// bigQueryNumericPrecisionAndScale returns the field's precision and scale, filling in
// BigQuery's implicit defaults for an unparameterized NUMERIC/BIGNUMERIC column.
func bigQueryNumericPrecisionAndScale(bqField *bigquery.FieldSchema) (int16, int16) {
	precision := int16(bqField.Precision)
	scale := int16(bqField.Scale)
	if precision == 0 && scale == 0 {
		switch bqField.Type {
		case bigquery.NumericFieldType:
			precision = bigquery.NumericPrecisionDigits
			scale = bigquery.NumericScaleDigits
		case bigquery.BigNumericFieldType:
			precision = bigquery.BigNumericPrecisionDigits
			scale = bigquery.BigNumericScaleDigits
		}
	}
	return precision, scale
}

func BigQueryFieldToQField(bqField *bigquery.FieldSchema) types.QField {
	precision, scale := bigQueryNumericPrecisionAndScale(bqField)

	return types.QField{
		Name:         bqField.Name,
		Type:         BigQueryTypeToQValueKind(bqField),
		OriginalType: string(bqField.Type),
		Precision:    precision,
		Scale:        scale,
		Nullable:     !bqField.Required,
	}
}

// bigQueryColumnSelectSQL returns the SELECT list entry for a source column. Both the
// snapshot export and the CDC pull queries select columns through it, so BigQuery
// does every conversion the destination needs and both paths land identical values:
// Parquet export and the Go client then only see types they read natively.
func bigQueryColumnSelectSQL(field *bigquery.FieldSchema) string {
	name := quotedIdentifier(field.Name)
	// BigQuery stores a NULL array as [] and returns NULL arrays as [], so a REPEATED
	// column is never NULL and needs no IF, unlike the scalar case below.
	if field.Repeated {
		if field.Type == bigquery.JSONFieldType {
			// QValueKindArrayJSON is a single JSON array string.
			return fmt.Sprintf("TO_JSON_STRING(%s) AS %s", name, name)
		}
		element := bigQueryValueSelectSQL(field, "e")
		if element == "e" {
			return name
		}
		return fmt.Sprintf("ARRAY(SELECT %s FROM UNNEST(%s) AS e WITH OFFSET AS o ORDER BY o) AS %s", element, name, name)
	}
	if value := bigQueryValueSelectSQL(field, name); value != name {
		// TO_JSON_STRING returns 'null' for NULL.
		if field.Type == bigquery.JSONFieldType || field.Type == bigquery.RecordFieldType {
			value = fmt.Sprintf("IF(%s IS NULL, NULL, %s)", name, value)
		}
		return value + " AS " + name
	}
	return name
}

// bigQueryValueSelectSQL converts one value of field, or one element when field is repeated.
func bigQueryValueSelectSQL(field *bigquery.FieldSchema, value string) string {
	switch field.Type {
	case bigquery.JSONFieldType, bigquery.RecordFieldType:
		// Parquet has no JSON type, and reads a STRUCT as a ClickHouse Tuple.
		return fmt.Sprintf("TO_JSON_STRING(%s)", value)
	case bigquery.GeographyFieldType:
		return fmt.Sprintf("ST_AsText(%s)", value)
	case bigquery.DateTimeFieldType:
		// The wall-clock reading as a UTC TIMESTAMP, which Parquet carries to ClickHouse intact.
		return fmt.Sprintf("CAST(%s AS TIMESTAMP)", value)
	case bigquery.IntervalFieldType, bigquery.RangeFieldType:
		// Parquet export rejects INTERVAL, and the Go client misreads some INTERVAL and nested RANGE values.
		return fmt.Sprintf("CAST(%s AS STRING)", value)
	case bigquery.BytesFieldType:
		if field.Repeated {
			// QValueKindArrayString holds text.
			return fmt.Sprintf("TO_BASE64(%s)", value)
		}
	}
	return value
}

// qvalueFromBigQueryValue converts a value selected by bigQueryColumnSelectSQL into
// qfield's kind, which BigQueryFieldToQField derived from the source column.
func qvalueFromBigQueryValue(qfield types.QField, value bigquery.Value) (types.QValue, error) {
	if value == nil {
		return types.QValueNull(qfield.Type), nil
	}

	switch qfield.Type {
	case types.QValueKindBoolean:
		v, ok := value.(bool)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueBoolean{Val: v}, nil
	case types.QValueKindInt64:
		v, ok := value.(int64)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueInt64{Val: v}, nil
	case types.QValueKindFloat64:
		v, ok := value.(float64)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueFloat64{Val: v}, nil
	case types.QValueKindBytes:
		v, ok := value.([]byte)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueBytes{Val: v}, nil
	case types.QValueKindString:
		v, ok := value.(string)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueString{Val: v}, nil
	case types.QValueKindJSON:
		v, ok := value.(string)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueJSON{Val: v}, nil
	case types.QValueKindArrayJSON:
		v, ok := value.(string)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueArrayJSON{Val: v}, nil
	case types.QValueKindGeography:
		v, ok := value.(string)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueGeography{Val: v}, nil
	case types.QValueKindInterval:
		v, ok := value.(string)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueInterval{Val: v}, nil
	case types.QValueKindTimestampTZ:
		v, ok := value.(time.Time)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueTimestampTZ{Val: v}, nil
	case types.QValueKindTimestamp:
		// DATETIME, selected as a UTC TIMESTAMP.
		v, ok := value.(time.Time)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueTimestamp{Val: v.UTC()}, nil
	case types.QValueKindDate:
		v, ok := value.(civil.Date)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueDate{Val: v.In(time.UTC)}, nil
	case types.QValueKindTime:
		v, ok := value.(civil.Time)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		return types.QValueTime{Val: civilTimeToDuration(v)}, nil
	case types.QValueKindNumeric:
		v, ok := value.(*big.Rat)
		if !ok {
			return nil, unexpectedBigQueryValueType(qfield, value)
		}
		scale, err := numericRoundingScale(qfield)
		if err != nil {
			return nil, err
		}
		return types.QValueNumeric{
			Val:       decimal.NewFromBigRat(v, int32(scale)),
			Precision: qfield.Precision,
			Scale:     qfield.Scale,
		}, nil
	}

	values, ok := value.([]bigquery.Value)
	if !ok {
		return nil, unexpectedBigQueryValueType(qfield, value)
	}
	switch qfield.Type {
	case types.QValueKindArrayString:
		arr, err := castBigQueryArray[string](qfield, values)
		return types.QValueArrayString{Val: arr}, err
	case types.QValueKindArrayInterval:
		arr, err := castBigQueryArray[string](qfield, values)
		return types.QValueArrayInterval{Val: arr}, err
	case types.QValueKindArrayInt64:
		arr, err := castBigQueryArray[int64](qfield, values)
		return types.QValueArrayInt64{Val: arr}, err
	case types.QValueKindArrayFloat64:
		arr, err := castBigQueryArray[float64](qfield, values)
		return types.QValueArrayFloat64{Val: arr}, err
	case types.QValueKindArrayBoolean:
		arr, err := castBigQueryArray[bool](qfield, values)
		return types.QValueArrayBoolean{Val: arr}, err
	case types.QValueKindArrayTimestamp:
		// ARRAY<DATETIME>, selected as UTC TIMESTAMPs.
		arr, err := castBigQueryArray[time.Time](qfield, values)
		for i := range arr {
			arr[i] = arr[i].UTC()
		}
		return types.QValueArrayTimestamp{Val: arr}, err
	case types.QValueKindArrayTimestampTZ:
		arr, err := castBigQueryArray[time.Time](qfield, values)
		return types.QValueArrayTimestampTZ{Val: arr}, err
	case types.QValueKindArrayDate:
		dates, err := castBigQueryArray[civil.Date](qfield, values)
		if err != nil {
			return nil, err
		}
		arr := make([]time.Time, len(dates))
		for i, d := range dates {
			arr[i] = d.In(time.UTC)
		}
		return types.QValueArrayDate{Val: arr}, nil
	case types.QValueKindArrayTime:
		times, err := castBigQueryArray[civil.Time](qfield, values)
		if err != nil {
			return nil, err
		}
		arr := make([]time.Duration, len(times))
		for i, t := range times {
			arr[i] = civilTimeToDuration(t)
		}
		return types.QValueArrayTime{Val: arr}, nil
	case types.QValueKindArrayNumeric:
		rats, err := castBigQueryArray[*big.Rat](qfield, values)
		if err != nil {
			return nil, err
		}
		scale, err := numericRoundingScale(qfield)
		if err != nil {
			return nil, err
		}
		arr := make([]decimal.Decimal, len(rats))
		for i, r := range rats {
			arr[i] = decimal.NewFromBigRat(r, int32(scale))
		}
		return types.QValueArrayNumeric{Val: arr, Precision: qfield.Precision, Scale: qfield.Scale}, nil
	default:
		return nil, fmt.Errorf("unsupported BigQuery column kind %s for column %s", qfield.Type, qfield.Name)
	}
}

func unexpectedBigQueryValueType(qfield types.QField, value bigquery.Value) error {
	return fmt.Errorf("unexpected BigQuery value type %T for column %s", value, qfield.Name)
}

// castBigQueryArray asserts every element of a REPEATED column's values to T,
// mirroring the analogous helper in the cockroachdb connector's qvalue_convert.go.
func castBigQueryArray[T any](qfield types.QField, values []bigquery.Value) ([]T, error) {
	arr := make([]T, len(values))
	for i, v := range values {
		t, ok := v.(T)
		if !ok {
			return nil, fmt.Errorf("array column %s: element %d has unexpected type %T", qfield.Name, i, v)
		}
		arr[i] = t
	}
	return arr, nil
}

// civilTimeToDuration converts a civil.Time (BigQuery TIME) into the time.Duration
// since midnight that types.QValueTime expects.
func civilTimeToDuration(t civil.Time) time.Duration {
	return time.Duration(t.Hour)*time.Hour +
		time.Duration(t.Minute)*time.Minute +
		time.Duration(t.Second)*time.Second +
		time.Duration(t.Nanosecond)*time.Nanosecond
}
