package connclickhouse

import (
	"slices"
	"testing"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	chvalidate "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
)

func TestEngineToStringExhaustive(t *testing.T) {
	for enumVal := range protos.TableEngine_name {
		_, err := engineToString(protos.TableEngine(enumVal))
		assert.NoErrorf(t, err, "engineToString(%v) failed", protos.TableEngine(enumVal))
	}
}

// TestCheckNativeJSONSetting checks that PEERDB_CLICKHOUSE_ENABLE_JSON is rejected on a ClickHouse without the
// native JSON type instead of silently mapping JSON columns to String.
func TestCheckNativeJSONSetting(t *testing.T) {
	t.Parallel()

	on := map[string]string{"PEERDB_CLICKHOUSE_ENABLE_JSON": "true"}
	off := map[string]string{"PEERDB_CLICKHOUSE_ENABLE_JSON": "false"}
	v25_2 := &chproto.Version{Major: 25, Minor: 2, Patch: 1}
	v25_3 := &chproto.Version{Major: 25, Minor: 3}
	v26_6 := &chproto.Version{Major: 26, Minor: 6}

	require.NoError(t, checkNativeJSONSetting(t.Context(), on, v25_3))
	require.NoError(t, checkNativeJSONSetting(t.Context(), on, v26_6))
	require.NoError(t, checkNativeJSONSetting(t.Context(), off, v25_2))
	require.NoError(t, checkNativeJSONSetting(t.Context(), off, nil))

	err := checkNativeJSONSetting(t.Context(), on, v25_2)
	require.ErrorContains(t, err, "25.3 or newer")
	require.ErrorContains(t, err, "25.2.1")
	err = checkNativeJSONSetting(t.Context(), on, nil)
	require.ErrorContains(t, err, "unknown")
}

// TestNullableMismatchColumns checks which Nullable columns of an existing destination table are reported
// when the mirror normalizes their nullable source column as non-nullable.
func TestNullableMismatchColumns(t *testing.T) {
	t.Parallel()

	srcSchema := func(nullableEnabled bool) *protos.TableSchema {
		return &protos.TableSchema{
			NullableEnabled: nullableEnabled,
			Columns: []*protos.FieldDescription{
				{Name: "id", Type: "int64"},
				{Name: "points", Type: "numeric", Nullable: true},
				{Name: "state", Type: "string", Nullable: true},
				{Name: "started", Type: "timestamp", Nullable: true},
				{Name: "tags", Type: "array_string", Nullable: true},
				{Name: "owner", Type: "string", Nullable: true},
				{Name: "missing", Type: "string", Nullable: true},
			},
		}
	}
	dstSchema := []chvalidate.ClickHouseColumn{
		{Name: "id", Type: "Nullable(Int64)"}, // source column is NOT NULL, so no NULL can arrive
		{Name: "points", Type: "Nullable(Decimal(76, 38))"},
		{Name: "state", Type: "LowCardinality(Nullable(String))"},
		{Name: "started", Type: "Nullable(DateTime64(6))"}, // normalized with an OrNull parser
		{Name: "tags", Type: "Array(Nullable(String))"},    // the column itself is not Nullable
		{Name: "owner_name", Type: "String"},
	}
	noSettings := &protos.TableMapping{}

	require.Equal(t, []string{"points", "state"}, nullableMismatchColumns(srcSchema(false), dstSchema, noSettings))
	require.Empty(t, nullableMismatchColumns(srcSchema(true), dstSchema, noSettings))
	require.Empty(t, nullableMismatchColumns(srcSchema(false), nil, noSettings))

	// a type override that is not Nullable is extracted as is, so source NULLs become default values
	withSettings := &protos.TableMapping{Columns: []*protos.ColumnSetting{
		{SourceName: "points", NullableEnabled: true},
		{SourceName: "owner", DestinationName: "owner_name"},
		{SourceName: "started", DestinationType: "String"},
	}}
	renamed := append(slices.Clone(dstSchema[:5]), chvalidate.ClickHouseColumn{Name: "owner_name", Type: "Nullable(String)"})
	renamed[3].Type = "Nullable(String)"
	require.Equal(t, []string{"state", "started", "owner_name"}, nullableMismatchColumns(srcSchema(false), renamed, withSettings))

	// type overrides that keep NULL: Nullable types, and date and time types parsed with ...OrNull functions
	keepNull := &protos.TableMapping{Columns: []*protos.ColumnSetting{
		{SourceName: "points", DestinationType: "Nullable(Decimal(76, 38))"},
		{SourceName: "state", DestinationType: "LowCardinality(Nullable(String))"},
		{SourceName: "started", DestinationType: "DateTime64(6)"},
		{SourceName: "owner", DestinationName: "owner_name", DestinationType: "Date32"},
	}}
	nullableOwner := append(slices.Clone(dstSchema[:5]), chvalidate.ClickHouseColumn{Name: "owner_name", Type: "Nullable(Date32)"})
	require.Empty(t, nullableMismatchColumns(srcSchema(false), nullableOwner, keepNull))
}
