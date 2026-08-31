package connmongo

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	jsoniter "github.com/json-iterator/go"
	"github.com/shopspring/decimal"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/PeerDB-io/peerdb/flow/model/qvalue"
	shared_mongo "github.com/PeerDB-io/peerdb/flow/pkg/mongo"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// BsonToQValueConverter converts BSON values into QValues following the MongoDB ClickPipes type mapping
// (https://clickhouse.com/docs/integrations/clickpipes/mongodb/datatypes).
//
// Arrays correspond to typed array QValues when the destination column kind is one of the array kinds
// QValueFromBsonValue dispatches:
// - Each element must map to the kind's element. e.g. an array of 32/64-bit integers into an Int64 array.
// - All elements in the array must have the same type, the one hinted by the mapping through `maybeExpectedKind`.
// - Null elements take the element type's zero value.
type BsonToQValueConverter interface {
	// QValueStringFromId converts a raw _id value to a QValueString.
	QValueStringFromId(id bson.RawValue, version uint32) (types.QValueString, error)
	// QValueJSONFromDocument converts a raw BSON document (Object) to a QValueJSON.
	QValueJSONFromDocument(raw bson.Raw) (types.QValueJSON, error)
	// QValueArrayJSONFromArray converts a raw BSON array to a QValueArrayJSON holding its JSON form.
	QValueArrayJSONFromArray(arr bson.RawArray) (types.QValueArrayJSON, error)
	// QValueFromBsonValue converts any BSON value to the QValue.
	// `maybeExpectedKind` hints the elements types.
	// IMPORTANT: This is the method defining what types are structured as QValues and how
	// in structured ingestion.
	QValueFromBsonValue(v bson.RawValue, maybeExpectedKind types.QValueKind) (types.QValue, error)
	// QValueFromBsonValueAsKind converts a BSON value to a requested projection type.
	QValueFromBsonValueAsKind(v bson.RawValue, kind types.QValueKind) (types.QValue, error)
	QValueStringFromObjectID(oid bson.ObjectID) types.QValueString
	QValueStringFromString(s string) types.QValueString
}

// DirectBsonConverter converts BSON directly to JSON string without intermediate deserialization,
// it uses jsoniter.Stream to build JSON output incrementally into a reusable buffer (to avoid allocation)
type DirectBsonConverter struct {
	stream *jsoniter.Stream
}

func NewDirectBsonConverter() *DirectBsonConverter {
	return &DirectBsonConverter{
		// technically we write JSON directly via raw stream methods and do not use jsoniter's
		// config-driven serialization specified here, but this config is applied consistent with our
		// custom serialization so specifying it here for consistency
		stream: jsoniter.NewStream(jsoniter.ConfigCompatibleWithStandardLibrary, nil, 512),
	}
}

func (c *DirectBsonConverter) QValueJSONFromDocument(raw bson.Raw) (types.QValueJSON, error) {
	c.stream.Reset(nil)
	if err := shared_mongo.RawDocumentToJSON(bsoncore.Document(raw), c.stream); err != nil {
		return types.QValueJSON{}, fmt.Errorf("failed to convert document: %w", err)
	}
	return types.QValueJSON{Val: string(c.stream.Buffer())}, nil
}

func (c *DirectBsonConverter) QValueArrayJSONFromArray(arr bson.RawArray) (types.QValueArrayJSON, error) {
	c.stream.Reset(nil)
	if err := shared_mongo.RawArrayToJSON(bsoncore.Array(arr), c.stream); err != nil {
		return types.QValueArrayJSON{}, fmt.Errorf("failed to convert array: %w", err)
	}
	return types.QValueArrayJSON{Val: string(c.stream.Buffer())}, nil
}

func typedArrayFromBson[Q types.QValue, T any](
	c *DirectBsonConverter, arr bson.RawArray, expectedKind types.QValueKind, element func(Q) T,
) ([]T, error) {
	rawValues, err := arr.Values()
	if err != nil {
		return nil, fmt.Errorf("failed to read array elements: %w", err)
	}
	var want Q
	values := make([]T, 0, len(rawValues))
	for i, rawValue := range rawValues {
		if rawValue.Type == bson.TypeNull {
			var zero T
			values = append(values, zero)
			continue
		}
		qValue, err := c.QValueFromBsonValue(rawValue, expectedKind)
		if err != nil {
			return nil, fmt.Errorf("failed to convert array element %d: %w", i, err)
		}
		typed, ok := qValue.(Q)
		if !ok {
			return nil, fmt.Errorf("array element %d maps to %s, not %s", i, qValue.Kind(), want.Kind())
		}
		values = append(values, element(typed))
	}
	return values, nil
}

// QValueFromBsonValue converts a single BSON value to the requested QValueKind.
// Missing/null/undefined values and values whose type cannot be coerced yield a
// typed NULL so that heterogeneous MongoDB data cannot stall replication.
func (c *DirectBsonConverter) QValueFromBsonValueAsKind(v bson.RawValue, kind types.QValueKind) (types.QValue, error) {
	if v.IsZero() || v.Type == bson.TypeNull || v.Type == bson.TypeUndefined {
		return types.QValueNull(kind), nil
	}

	switch kind {
	case types.QValueKindString:
		s, ok := c.bsonToString(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueString{Val: s}, nil
	case types.QValueKindBoolean:
		b, ok := bsonToBool(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueBoolean{Val: b}, nil
	case types.QValueKindInt8, types.QValueKindInt16, types.QValueKindInt32, types.QValueKindInt64:
		n, ok := bsonToInt64(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		switch kind {
		case types.QValueKindInt8:
			return types.QValueInt8{Val: int8(n)}, nil
		case types.QValueKindInt16:
			return types.QValueInt16{Val: int16(n)}, nil
		case types.QValueKindInt32:
			return types.QValueInt32{Val: int32(n)}, nil
		default:
			return types.QValueInt64{Val: n}, nil
		}
	case types.QValueKindFloat32:
		f, ok := bsonToFloat64(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueFloat32{Val: float32(f)}, nil
	case types.QValueKindFloat64:
		f, ok := bsonToFloat64(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueFloat64{Val: f}, nil
	case types.QValueKindNumeric:
		d, ok := bsonToDecimal(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueNumeric{Val: d}, nil
	case types.QValueKindTimestamp:
		t, ok := bsonToTime(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueTimestamp{Val: t}, nil
	case types.QValueKindTimestampTZ:
		t, ok := bsonToTime(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueTimestampTZ{Val: t}, nil
	case types.QValueKindDate:
		t, ok := bsonToTime(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueDate{Val: t}, nil
	case types.QValueKindUUID:
		u, ok := bsonToUUID(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueUUID{Val: u}, nil
	case types.QValueKindBytes:
		b, ok := bsonToBytes(v)
		if !ok {
			return types.QValueNull(kind), nil
		}
		return types.QValueBytes{Val: b}, nil
	case types.QValueKindJSON, types.QValueKindJSONB:
		c.stream.Reset(nil)
		if err := rawValueToJSON(bsoncore.Value{Type: bsoncore.Type(v.Type), Data: v.Value}, c.stream); err != nil {
			return nil, fmt.Errorf("failed to convert value to JSON: %w", err)
		}
		return types.QValueJSON{Val: string(c.stream.Buffer()), IsArray: v.Type == bson.TypeArray}, nil
	default:
		return nil, fmt.Errorf("unsupported destination type %q for MongoDB typed projection", kind)
	}
}

// bsonToString renders any scalar BSON value as text; documents/arrays fall back
// to their JSON serialization.
func (c *DirectBsonConverter) bsonToString(v bson.RawValue) (string, bool) {
	switch v.Type {
	case bson.TypeString:
		return v.StringValue(), true
	case bson.TypeObjectID:
		return v.ObjectID().Hex(), true
	case bson.TypeInt32:
		return strconv.FormatInt(int64(v.Int32()), 10), true
	case bson.TypeInt64:
		return strconv.FormatInt(v.Int64(), 10), true
	case bson.TypeDouble:
		return strconv.FormatFloat(v.Double(), 'f', -1, 64), true
	case bson.TypeBoolean:
		return strconv.FormatBool(v.Boolean()), true
	case bson.TypeDateTime:
		return v.Time().UTC().Format(time.RFC3339Nano), true
	case bson.TypeDecimal128:
		return v.Decimal128().String(), true
	default:
		c.stream.Reset(nil)
		if err := rawValueToJSON(bsoncore.Value{Type: bsoncore.Type(v.Type), Data: v.Value}, c.stream); err != nil {
			return "", false
		}
		return string(c.stream.Buffer()), true
	}
}

func bsonToInt64(v bson.RawValue) (int64, bool) {
	switch v.Type {
	case bson.TypeInt32:
		return int64(v.Int32()), true
	case bson.TypeInt64:
		return v.Int64(), true
	case bson.TypeDouble:
		return int64(v.Double()), true
	case bson.TypeBoolean:
		if v.Boolean() {
			return 1, true
		}
		return 0, true
	case bson.TypeString:
		if n, err := strconv.ParseInt(strings.TrimSpace(v.StringValue()), 10, 64); err == nil {
			return n, true
		}
	}
	return 0, false
}

func bsonToFloat64(v bson.RawValue) (float64, bool) {
	switch v.Type {
	case bson.TypeDouble:
		return v.Double(), true
	case bson.TypeInt32:
		return float64(v.Int32()), true
	case bson.TypeInt64:
		return float64(v.Int64()), true
	case bson.TypeString:
		if f, err := strconv.ParseFloat(strings.TrimSpace(v.StringValue()), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

func bsonToBool(v bson.RawValue) (bool, bool) {
	switch v.Type {
	case bson.TypeBoolean:
		return v.Boolean(), true
	case bson.TypeInt32:
		return v.Int32() != 0, true
	case bson.TypeInt64:
		return v.Int64() != 0, true
	case bson.TypeDouble:
		return v.Double() != 0, true
	case bson.TypeString:
		if b, err := strconv.ParseBool(strings.TrimSpace(v.StringValue())); err == nil {
			return b, true
		}
	}
	return false, false
}

func bsonToTime(v bson.RawValue) (time.Time, bool) {
	switch v.Type {
	case bson.TypeDateTime:
		return v.Time().UTC(), true
	case bson.TypeTimestamp:
		t, _ := v.Timestamp()
		return time.Unix(int64(t), 0).UTC(), true
	case bson.TypeString:
		if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(v.StringValue())); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func bsonToUUID(v bson.RawValue) (uuid.UUID, bool) {
	switch v.Type {
	case bson.TypeString:
		if u, err := uuid.Parse(v.StringValue()); err == nil {
			return u, true
		}
	case bson.TypeBinary:
		_, data := v.Binary()
		if u, err := uuid.FromBytes(data); err == nil {
			return u, true
		}
	}
	return uuid.UUID{}, false
}

func bsonToBytes(v bson.RawValue) ([]byte, bool) {
	switch v.Type {
	case bson.TypeBinary:
		_, data := v.Binary()
		return data, true
	case bson.TypeString:
		return []byte(v.StringValue()), true
	}
	return nil, false
}

func bsonToDecimal(v bson.RawValue) (decimal.Decimal, bool) {
	switch v.Type {
	case bson.TypeDecimal128:
		if d, err := decimal.NewFromString(v.Decimal128().String()); err == nil {
			return d, true
		}
	case bson.TypeInt32:
		return decimal.NewFromInt(int64(v.Int32())), true
	case bson.TypeInt64:
		return decimal.NewFromInt(v.Int64()), true
	case bson.TypeDouble:
		return decimal.NewFromFloat(v.Double()), true
	case bson.TypeString:
		if d, err := decimal.NewFromString(strings.TrimSpace(v.StringValue())); err == nil {
			return d, true
		}
	}
	return decimal.Decimal{}, false
}

func (c *DirectBsonConverter) QValueStringFromId(id bson.RawValue, version uint32) (types.QValueString, error) {
	if version >= shared.InternalVersion_MongoDBIdWithoutRedundantQuotes {
		switch id.Type {
		case bson.TypeObjectID:
			return c.QValueStringFromObjectID(id.ObjectID()), nil
		case bson.TypeString:
			return c.QValueStringFromString(id.StringValue()), nil
		}
	}
	c.stream.Reset(nil)
	if err := shared_mongo.RawValueToJSON(bsoncore.Value{Type: bsoncore.Type(id.Type), Data: id.Value}, c.stream); err != nil {
		return types.QValueString{}, fmt.Errorf("failed to convert %s: %w", DefaultDocumentKeyColumnName, err)
	}
	return types.QValueString{Val: string(c.stream.Buffer())}, nil
}

// Used internally to represent an element of an array of JSON, which may be null.
type nullableJSONElement struct {
	value    string
	hasValue bool
}

func (element nullableJSONElement) String() string {
	if !element.hasValue {
		return "null"
	}
	return element.value
}

// IMPORTANT: This is the method defining what types are structured as QValues and how
// in structured ingestion.
func (c *DirectBsonConverter) QValueFromBsonValue(rv bson.RawValue, maybeExpectedKind types.QValueKind) (types.QValue, error) {
	if rv.IsZero() {
		return types.QValueNull(maybeExpectedKind), nil
	}
	v := bsoncore.Value{Type: bsoncore.Type(rv.Type), Data: rv.Value}
	switch v.Type {
	case bsoncore.TypeDouble:
		return types.QValueFloat64{Val: v.Double()}, nil

	case bsoncore.TypeString:
		return c.QValueStringFromString(v.StringValue()), nil

	case bsoncore.TypeEmbeddedDocument:
		// Nested documents are encoded as `QValueJSON`.
		return c.QValueJSONFromDocument(bson.Raw(v.Document()))

	case bsoncore.TypeArray:
		// NOTE: Ideally, we would infer the array element type from the BSON array itself,
		// recursively applying `QValueFromBsonValue` on one or more of its elements.
		// In practice, it's better not to re-implement an inference step that already took place
		// when the mappings were generated so we try to bring the value extraction in line with
		// the expected kind.
		arr := bson.RawArray(v.Array())
		switch maybeExpectedKind {
		case types.QValueKindArrayString:
			values, err := typedArrayFromBson(c, arr, types.QValueKindString, func(q types.QValueString) string { return q.Val })
			return types.QValueArrayString{Val: values}, err
		case types.QValueKindArrayInt64:
			values, err := typedArrayFromBson(c, arr, types.QValueKindInt64, func(q types.QValueInt64) int64 { return q.Val })
			return types.QValueArrayInt64{Val: values}, err
		case types.QValueKindArrayFloat64:
			values, err := typedArrayFromBson(c, arr, types.QValueKindFloat64, func(q types.QValueFloat64) float64 { return q.Val })
			return types.QValueArrayFloat64{Val: values}, err
		case types.QValueKindArrayBoolean:
			values, err := typedArrayFromBson(c, arr, types.QValueKindBoolean, func(q types.QValueBoolean) bool { return q.Val })
			return types.QValueArrayBoolean{Val: values}, err
		case types.QValueKindArrayTimestamp:
			values, err := typedArrayFromBson(c, arr, types.QValueKindTimestamp, func(q types.QValueTimestamp) time.Time { return q.Val })
			return types.QValueArrayTimestamp{Val: values}, err
		case types.QValueKindArrayJSON, types.QValueKindArrayJSONB:
			values, err := typedArrayFromBson(c, arr, types.QValueKindJSON, func(q types.QValueJSON) nullableJSONElement {
				return nullableJSONElement{value: q.Val, hasValue: true}
			})
			if err != nil {
				return nil, err
			}
			var builder strings.Builder
			builder.WriteByte('[')
			for i, value := range values {
				if i > 0 {
					builder.WriteByte(',')
				}
				builder.WriteString(value.String())
			}
			builder.WriteByte(']')
			return types.QValueArrayJSON{Val: builder.String()}, nil
		default:
			// In this case, the destination column is not compatible with the Array[T] kind,
			// so we can not use `T` to project the array elements types.
			// In this case the data is malformed and so will it be flagged if we return an Array of JSON
			// given that the destination column is not an array.
			// The returned QValue holds the array as JSON, preserving the original data for inspection in
			// malformed data column.
			return c.QValueArrayJSONFromArray(arr)
		}

	case bsoncore.TypeBinary:
		subtype, data := v.Binary()
		c.stream.Reset(nil)
		shared_mongo.WriteBinaryJSON(c.stream, subtype, data)
		return types.QValueJSON{Val: string(c.stream.Buffer())}, nil

	case bsoncore.TypeObjectID:
		return c.QValueStringFromObjectID(v.ObjectID()), nil

	case bsoncore.TypeBoolean:
		return types.QValueBoolean{Val: v.Boolean()}, nil

	case bsoncore.TypeDateTime:
		// BSON dates span ±292 million years: clamped here like the initial load does, as CDC
		// renders them as text ClickHouse cannot parse beyond four digit years.
		return types.QValueTimestamp{Val: qvalue.ClampToClickHouseTime(shared_mongo.RawDateTimeToTime(v))}, nil

	case bsoncore.TypeNull:
		return types.QValueNull(maybeExpectedKind), nil

	case bsoncore.TypeRegex:
		pattern, options := v.Regex()
		c.stream.Reset(nil)
		shared_mongo.WriteRegexJSON(c.stream, pattern, options)
		return types.QValueJSON{Val: string(c.stream.Buffer())}, nil

	case bsoncore.TypeJavaScript:
		// Code is interpreted as a string.
		return types.QValueString{Val: v.JavaScript()}, nil

	case bsoncore.TypeSymbol: // deprecated type, kept for backwards-compatibility
		return c.QValueStringFromString(v.Symbol()), nil

	case bsoncore.TypeTimestamp:
		t, i := v.Timestamp()
		c.stream.Reset(nil)
		shared_mongo.WriteTimestampJSON(c.stream, t, i)
		return types.QValueJSON{Val: string(c.stream.Buffer())}, nil

	// We use the `maybeExpectedKind` hint to resolve cases where MongoDB driver
	// reports 5.0 as an integer.

	case bsoncore.TypeInt32:
		switch maybeExpectedKind {
		case types.QValueKindFloat32:
			return types.QValueFloat32{Val: float32(v.Int32())}, nil
		case types.QValueKindFloat64:
			return types.QValueFloat64{Val: float64(v.Int32())}, nil
		default:
			return types.QValueInt64{Val: int64(v.Int32())}, nil
		}

	case bsoncore.TypeInt64:
		switch maybeExpectedKind {
		case types.QValueKindFloat32:
			return types.QValueFloat32{Val: float32(v.Int64())}, nil
		case types.QValueKindFloat64:
			return types.QValueFloat64{Val: float64(v.Int64())}, nil
		default:
			return types.QValueInt64{Val: v.Int64()}, nil
		}

	case bsoncore.TypeDecimal128:
		h, l := v.Decimal128()
		return types.QValueString{Val: bson.NewDecimal128(h, l).String()}, nil

	default:
		// Undefined, MinKey, MaxKey, DBPointer and CodeWithScope are deprecated and not part of the documented
		// mapping; they are rendered as JSON exactly as they are inside a full document.
		c.stream.Reset(nil)
		if err := shared_mongo.RawValueToJSON(v, c.stream); err != nil {
			return nil, fmt.Errorf("failed to convert %s value: %w", v.Type.String(), err)
		}
		return types.QValueJSON{Val: string(c.stream.Buffer())}, nil
	}
}

func (c *DirectBsonConverter) QValueStringFromObjectID(oid bson.ObjectID) types.QValueString {
	return types.QValueString{Val: oid.Hex()}
}

func (c *DirectBsonConverter) QValueStringFromString(s string) types.QValueString {
	return types.QValueString{Val: s}
}
