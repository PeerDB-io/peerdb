package connmysql

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model/qvalue"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// TestQkindFromMysqlColumnTypeMariaDB covers the MariaDB-only types as they appear in
// information_schema (the snapshot/QRep path), which is how these columns are typed
// since the DDL parser rejects them.
func TestQkindFromMysqlColumnTypeMariaDB(t *testing.T) {
	for _, tc := range []struct {
		dataType string
		want     types.QValueKind
	}{
		{"uuid", types.QValueKindUUID},
		{"inet4", types.QValueKindINET},
		{"inet6", types.QValueKindINET},
	} {
		t.Run(tc.dataType, func(t *testing.T) {
			qkind, err := QkindFromMysqlColumnType(tc.dataType, true, shared.InternalVersion_Latest)
			require.NoError(t, err)
			require.Equal(t, tc.want, qkind)
		})
	}
}

func TestQkindFromMysqlColumnTypeCompressed(t *testing.T) {
	for _, ct := range []string{
		"varchar(100) /*M!100301 COMPRESSED*/",
		"text /*M!100301 COMPRESSED*/",
		"blob /*M!100301 COMPRESSED*/",
	} {
		t.Run(ct, func(t *testing.T) {
			_, err := QkindFromMysqlColumnType(ct, true, shared.InternalVersion_Latest)
			require.ErrorContains(t, err, "COMPRESSED")
		})
	}
}

func TestQkindFromMysqlType_Bit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint32
		want    types.QValueKind
	}{
		{"first version maps BIT to Int64", shared.InternalVersion_First, types.QValueKindInt64},
		{
			"version just before the gate maps BIT to Int64",
			shared.InternalVersion_MySQLConvertBitToUInt64 - 1,
			types.QValueKindInt64,
		},
		{
			"gating version maps BIT to UInt64",
			shared.InternalVersion_MySQLConvertBitToUInt64,
			types.QValueKindUInt64,
		},
		{"latest version maps BIT to UInt64", shared.InternalVersion_Latest, types.QValueKindUInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qkind, err := qkindFromMysqlType(mysql.MYSQL_TYPE_BIT, false, 0, tc.version)
			require.NoError(t, err)
			require.Equal(t, tc.want, qkind)
		})
	}
}

func TestQkindFromMysqlColumnType_Set(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata bool
		version  uint32
		want     types.QValueKind
	}{
		{"with metadata maps SET to String", true, shared.InternalVersion_Latest, types.QValueKindString},
		{"without metadata, before gate maps SET to String", false, shared.InternalVersion_MySQL5ConvertSetsToInts - 1, types.QValueKindString},
		{"without metadata, gate maps SET to Uint64Set", false, shared.InternalVersion_MySQL5ConvertSetsToInts, types.QValueKindUint64Set},
		{"without metadata, latest maps SET to Uint64Set", false, shared.InternalVersion_Latest, types.QValueKindUint64Set},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qkind, err := QkindFromMysqlColumnType("set('a','b','c')", tc.metadata, tc.version)
			require.NoError(t, err)
			require.Equal(t, tc.want, qkind)
		})
	}
}

func TestProcessTime(t *testing.T) {
	epoch := time.Unix(0, 0).UTC()
	for _, ts := range []struct {
		out time.Duration
		in  string
	}{
		{time.Date(1970, 1, 1, 23, 30, 0, 500000000, time.UTC).Sub(epoch), "23:30.5"},
		{time.Date(1970, 2, 3, 8, 0, 1, 0, time.UTC).Sub(epoch), "800:0:1"},
		{time.Date(1969, 11, 28, 15, 59, 59, 0, time.UTC).Sub(epoch), "-800:0:1"},
		{time.Date(1969, 11, 28, 15, 59, 58, 900000000, time.UTC).Sub(epoch), "-800:0:1.1"},
		{time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC).Sub(epoch), "1."},
		{time.Date(1970, 1, 1, 0, 12, 34, 0, time.UTC).Sub(epoch), "1234"},
		{time.Date(1970, 1, 1, 3, 12, 34, 0, time.UTC).Sub(epoch), "31234"},
		{time.Date(1970, 1, 1, 0, 0, 1, 120000000, time.UTC).Sub(epoch), "1.12"},
		{time.Date(1970, 1, 1, 0, 0, 1, 12000000, time.UTC).Sub(epoch), "1.012"},
		{time.Date(1970, 1, 1, 0, 0, 1, 12300000, time.UTC).Sub(epoch), "1.0123"},
		{time.Date(1970, 1, 1, 0, 0, 1, 1230000, time.UTC).Sub(epoch), "1.00123"},
		{time.Date(1970, 1, 1, 0, 0, 1, 1000, time.UTC).Sub(epoch), "1.000001"},
		{time.Date(1970, 1, 1, 0, 0, 1, 200, time.UTC).Sub(epoch), "1.0000002"},
		{time.Date(1970, 1, 1, 0, 0, 1, 30, time.UTC).Sub(epoch), "1.00000003"},
		{time.Date(1970, 1, 1, 0, 0, 1, 4, time.UTC).Sub(epoch), "1.000000004"},
		{0, "123.aa"},
		{0, "hh:00:00"},
		{0, "00:mm:00"},
		{0, "00:00:ss"},
		{0, "hh:00"},
		{0, "00:mm"},
		{0, "ss"},
		{0, "mm00"},
		{0, "00ss"},
		{0, "hh0000"},
		{0, "00mm00"},
		{0, "0000ss"},
	} {
		tm, err := processTime(ts.in)
		if tm == 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, ts.out, tm)
	}
}

func TestCompactMySQLJSON(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		// MySQL server-rendered text: space after ':' and ','.
		{`{"a": 1, "b": 2}`, `{"a":1,"b":2}`},
		// DOUBLE keeps its trailing zero; it is not renumbered.
		{`{"x": 1.0}`, `{"x":1.0}`},
		// Object key order is preserved (not lexicographically sorted).
		{`{"b": 1, "a": 2}`, `{"b":1,"a":2}`},
		// Nested arrays/objects.
		{`{"arr": [1, 2, {"k": "v"}]}`, `{"arr":[1,2,{"k":"v"}]}`},
		// Whitespace inside string values is untouched.
		{`{"s": "a, b: c"}`, `{"s":"a, b: c"}`},
		{`{}`, `{}`},
		{`[]`, `[]`},
	} {
		require.Equal(t, tc.want, compactMySQLJSON([]byte(tc.in)), "in=%q", tc.in)
	}

	// Invalid JSON falls back to the original bytes rather than dropping the value.
	require.Equal(t, `not json`, compactMySQLJSON([]byte(`not json`)))
}

func TestProcessGeometryData(t *testing.T) {
	qv, err := processGeometryData(nil)
	require.NoError(t, err)
	require.Equal(t, types.QValueGeometry{}, qv)

	qv, err = processGeometryData([]byte{})
	require.NoError(t, err)
	require.Equal(t, types.QValueGeometry{}, qv)

	// 1-4 bytes cannot be a valid SRID+WKB payload and is still rejected
	_, err = processGeometryData([]byte{0, 0, 0, 0})
	require.ErrorContains(t, err, "geometry data too short")

	// SRID prefix + WKB for POINT(1 2)
	point := []byte{
		0, 0, 0, 0, // SRID 0
		1,          // little-endian
		1, 0, 0, 0, // type: point
		0, 0, 0, 0, 0, 0, 0xf0, 0x3f, // x = 1
		0, 0, 0, 0, 0, 0, 0, 0x40, // y = 2
	}
	qv, err = processGeometryData(point)
	require.NoError(t, err)
	require.Equal(t, "POINT (1 2)", qv.Val)
}

// TestQValueFromMysql_WrapNonObjectJSON covers the three JSON conversion spots: the snapshot
// FieldValue path and the binlog row-event path for []byte and string payloads.
func TestQValueFromMysql_WrapNonObjectJSON(t *testing.T) {
	ev := &replication.TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_JSON}}
	logger := log.NewStructuredLogger(nil)
	var coercionReported bool

	for _, tc := range []struct {
		in          string
		wantWrapped string
	}{
		{`{"a": 1}`, `{"a":1}`},
		{`"dark"`, `{"_value":"dark"}`},
		{`[1, 2]`, `{"_value":[1,2]}`},
		{`null`, `{"_value":null}`},
	} {
		for _, wrap := range []bool{false, true} {
			want := compactMySQLJSON([]byte(tc.in))
			if wrap {
				want = tc.wantWrapped
			}

			fv := mysql.NewFieldValue(mysql.FieldValueTypeString, 0, []byte(tc.in))
			got, err := QValueFromMysqlFieldValue(types.QValueKindJSON, mysql.MYSQL_TYPE_JSON, fv, wrap)
			require.NoError(t, err)
			require.Equal(t, want, got.(types.QValueJSON).Val, "snapshot in=%q wrap=%v", tc.in, wrap)

			// the row-event path passes the server text through unchanged, so compare semantically
			for _, val := range []any{[]byte(tc.in), tc.in} {
				got, err := QValueFromMysqlRowEvent(ev, 0, nil, nil, types.QValueKindJSON, -1, val, nil, logger, &coercionReported, wrap)
				require.NoError(t, err)
				require.JSONEq(t, want, got.(types.QValueJSON).Val, "cdc in=%q (%T) wrap=%v", tc.in, val, wrap)
			}
		}
	}
}

// TestQValueFromMysql_MariaDBJSONKeepsText covers a MariaDB JSON column, which is a LONGTEXT on the wire:
// neither path compacts the text, and both still wrap non-object documents when asked.
func TestQValueFromMysql_MariaDBJSONKeepsText(t *testing.T) {
	ev := &replication.TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_BLOB}}
	logger := log.NewStructuredLogger(nil)
	var coercionReported bool

	for _, tc := range []struct {
		in          string
		wantWrapped string
	}{
		{`{"a": 1}`, `{"a": 1}`},
		{` {"a": 1} `, ` {"a": 1} `},
		{`"dark"`, `{"_value":"dark"}`},
		{`[1, 2]`, `{"_value":[1, 2]}`},
	} {
		for _, wrap := range []bool{false, true} {
			want := tc.in
			if wrap {
				want = tc.wantWrapped
			}

			fv := mysql.NewFieldValue(mysql.FieldValueTypeString, 0, []byte(tc.in))
			got, err := QValueFromMysqlFieldValue(types.QValueKindJSON, mysql.MYSQL_TYPE_BLOB, fv, wrap)
			require.NoError(t, err)
			require.Equal(t, want, got.(types.QValueJSON).Val, "snapshot in=%q wrap=%v", tc.in, wrap)

			got, err = QValueFromMysqlRowEvent(ev, 0, nil, nil, types.QValueKindJSON, -1, []byte(tc.in), nil, logger, &coercionReported, wrap)
			require.NoError(t, err)
			require.Equal(t, want, got.(types.QValueJSON).Val, "cdc in=%q wrap=%v", tc.in, wrap)
		}
	}
}

// TestQValueFromMysqlRowEvent_DecimalPrecision covers binlog decimals keeping the column's precision and scale,
// so a DECIMAL(40,0) value with 39 integer digits isn't cleared as if it were an unbounded numeric.
func TestQValueFromMysqlRowEvent_DecimalPrecision(t *testing.T) {
	ev := &replication.TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_NEWDECIMAL}}
	logger := log.NewStructuredLogger(nil)
	var coercionReported bool
	wide := decimal.RequireFromString("123859113600581650000000000000000000000")

	for _, tc := range []struct {
		name          string
		qkind         types.QValueKind
		typmod        int32
		val           decimal.Decimal
		wantPrecision int16
		wantScale     int16
		wantStored    decimal.Decimal
	}{
		{"decimal(40,0)", types.QValueKindNumeric, datatypes.MakeNumericTypmod(40, 0), wide, 40, 0, wide},
		{"unbounded", types.QValueKindNumeric, -1, wide, 0, 0, decimal.Zero},
		{"unset typmod", types.QValueKindNumeric, 0, wide, 0, 0, decimal.Zero},
		{
			"double changed to decimal", types.QValueKindFloat64, datatypes.MakeNumericTypmod(22, 0),
			decimal.RequireFromString("12.3456"), 0, 0, decimal.RequireFromString("12.3456"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := QValueFromMysqlRowEvent(
				ev, 0, nil, nil, tc.qkind, tc.typmod, tc.val, nil, logger, &coercionReported, false)
			require.NoError(t, err)
			numeric := got.(types.QValueNumeric)
			require.True(t, tc.val.Equal(numeric.Val))
			require.Equal(t, tc.wantPrecision, numeric.Precision)
			require.Equal(t, tc.wantScale, numeric.Scale)

			destType := qvalue.GetNumericDestinationType(numeric.Precision, numeric.Scale, protos.DBType_CLICKHOUSE, false)
			stored, _, _ := qvalue.TruncateNumeric(tc.val, destType.Precision, destType.Scale, protos.DBType_CLICKHOUSE, nil)
			require.True(t, tc.wantStored.Equal(stored), "stored %s, want %s", stored, tc.wantStored)
		})
	}
}

// TestQValueFromMysqlRowEvent_DateIntoTimestamp covers a source column changed from a datetime type to DATE
// while the pipe keeps the timestamp type: the date-only value surfaces as an incompatible column type.
func TestQValueFromMysqlRowEvent_DateIntoTimestamp(t *testing.T) {
	logger := log.NewStructuredLogger(slog.New(slog.DiscardHandler))
	var coercionReported bool

	for _, mytype := range []byte{mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE} {
		ev := &replication.TableMapEvent{
			Schema:     []byte("yamanai"),
			Table:      []byte("squushy_overtide"),
			ColumnName: [][]byte{[]byte("gamily")},
			ColumnType: []byte{mytype},
		}
		_, err := QValueFromMysqlRowEvent(ev, 0, nil, nil, types.QValueKindTimestamp, -1, "2012-04-15",
			nil, logger, &coercionReported, false)
		incompatible, ok := errors.AsType[*exceptions.MySQLIncompatibleColumnTypeError](err)
		require.True(t, ok, "mysql type %d: got %v", mytype, err)
		require.Equal(t, "yamanai.squushy_overtide", incompatible.TableName)
		require.Equal(t, "gamily", incompatible.ColumnName)
	}

	// a datetime column keeps returning the parse error, so a real parsing bug still classifies as OTHER
	ev := &replication.TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_DATETIME2}}
	_, err := QValueFromMysqlRowEvent(ev, 0, nil, nil, types.QValueKindTimestamp, -1, "2012-04-15",
		nil, logger, &coercionReported, false)
	require.Error(t, err)
	_, ok := errors.AsType[*exceptions.MySQLIncompatibleColumnTypeError](err)
	require.False(t, ok)
}
