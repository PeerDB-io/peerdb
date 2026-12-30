package connclickhouse

import (
	"strings"
	"testing"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// TestBuildQueryNullableDestinationTypeOverride checks the normalize query agrees with the table DDL on
// nullability for `destination_type` overrides: with nullability enabled, the DDL creates the column as
// Nullable(<type>) so the query has to extract Nullable(<type>) too, or JSON nulls turn into the type's
// default value. An override already spelled Nullable(...) is used as is on both sides.
func TestBuildQueryNullableDestinationTypeOverride(t *testing.T) {
	schema := &protos.TableSchema{
		TableIdentifier:   "src.t1",
		PrimaryKeyColumns: []string{"id"},
		System:            protos.TypeSystem_Q,
		NullableEnabled:   true,
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindString), TypeModifier: -1},
			{Name: "num", Type: string(types.QValueKindInt64), TypeModifier: -1, Nullable: true},
			{Name: "tag", Type: string(types.QValueKindString), TypeModifier: -1, Nullable: true},
		},
	}
	tableMapping := &protos.TableMapping{
		SourceTableIdentifier:      "src.t1",
		DestinationTableIdentifier: "t1_dst",
		Columns: []*protos.ColumnSetting{
			{SourceName: "num", DestinationType: "Int64"},
			{SourceName: "tag", DestinationType: "Nullable(String)"},
		},
	}

	query, err := NewNormalizeQueryGenerator(
		"t1_dst",
		map[string]*protos.TableSchema{"t1_dst": schema},
		[]*protos.TableMapping{tableMapping},
		1, 0,
		false, false,
		nil, "_peerdb_raw_t1", nil, false, "", 0, nil, protos.DBType_POSTGRES,
	).BuildQuery(t.Context())
	require.NoError(t, err)

	// nullable-enabled override extracts as Nullable, matching the Nullable(Int64) column the DDL creates
	require.Contains(t, query, `JSONExtract(_peerdb_data, 'num', 'Nullable(Int64)') AS `+"`num`")
	// an already-Nullable override is used verbatim, not double wrapped
	require.Contains(t, query, `JSONExtract(_peerdb_data, 'tag', 'Nullable(String)') AS `+"`tag`")
	require.NotContains(t, query, "Nullable(Nullable(")
}

// TestBuildQueryTimestampArrays checks timestamp arrays with Nullable elements, as structured ingestion
// declares them, take the clamped best-effort parsing of Array(DateTime64(6)): their elements are stored
// in the raw data as RFC 3339 strings, which a plain JSONExtract into the array type fails to parse on
// older ClickHouse versions, and does not clamp on newer ones.
func TestBuildQueryTimestampArrays(t *testing.T) {
	schema := &protos.TableSchema{
		TableIdentifier:   "src.t1",
		PrimaryKeyColumns: []string{"id"},
		System:            protos.TypeSystem_Q,
		NullableEnabled:   true,
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindString), TypeModifier: -1},
			{Name: "visits", Type: string(types.QValueKindArrayTimestamp), TypeModifier: -1, Nullable: true},
		},
	}
	tableMapping := &protos.TableMapping{
		SourceTableIdentifier:      "src.t1",
		DestinationTableIdentifier: "t1_dst",
		Columns:                    []*protos.ColumnSetting{{SourceName: "visits", DestinationType: "Array(Nullable(DateTime64(6)))"}},
	}

	query, err := NewNormalizeQueryGenerator(
		"t1_dst",
		map[string]*protos.TableSchema{"t1_dst": schema},
		[]*protos.TableMapping{tableMapping},
		1, 0,
		false, false,
		nil, "_peerdb_raw_t1", nil, false, "", 0, nil, protos.DBType_POSTGRES,
	).BuildQuery(t.Context())
	require.NoError(t, err)

	require.Contains(t, query, `arrayMap(x -> `+clampTimestamps("parseDateTime64BestEffortOrNull(x,6,'UTC')")+
		`,JSONExtract(_peerdb_data,'visits','Array(String)')) AS `+"`visits`")
	require.NotContains(t, query, `'Array(Nullable(DateTime64(6)))'`)
}

// TestBuildQueryArrayOfJSON checks arrays of JSON, stored in the raw data as a string holding the whole
// array, are parsed from that string.
// Extracting the array type straight from the field yields [].
func TestBuildQueryArrayOfJSON(t *testing.T) {
	schema := &protos.TableSchema{
		TableIdentifier:   "src.t1",
		PrimaryKeyColumns: []string{"id"},
		System:            protos.TypeSystem_Q,
		NullableEnabled:   true,
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindString), TypeModifier: -1},
			{Name: "docs", Type: string(types.QValueKindArrayJSON), TypeModifier: -1, Nullable: true},
			{Name: "docs_strict", Type: string(types.QValueKindArrayJSON), TypeModifier: -1, Nullable: true},
			{Name: "docs_lower", Type: string(types.QValueKindArrayJSON), TypeModifier: -1, Nullable: true},
		},
	}
	tableMapping := &protos.TableMapping{
		SourceTableIdentifier:      "src.t1",
		DestinationTableIdentifier: "t1_dst",
		Columns: []*protos.ColumnSetting{
			{SourceName: "docs", DestinationType: "Array(Nullable(JSON))"},
			{SourceName: "docs_strict", DestinationType: "Array(JSON)"},
			// ClickHouse stores Array(json) as Array(JSON), so it is extracted the same way
			{SourceName: "docs_lower", DestinationType: "Array(json)"},
		},
	}

	query, err := NewNormalizeQueryGenerator(
		"t1_dst",
		map[string]*protos.TableSchema{"t1_dst": schema},
		[]*protos.TableMapping{tableMapping},
		1, 0,
		false, false,
		nil, "_peerdb_raw_t1", nil, false, "", 0, nil, protos.DBType_POSTGRES,
	).BuildQuery(t.Context())
	require.NoError(t, err)

	require.Contains(t, query,
		`JSONExtract(JSONExtractString(_peerdb_data, 'docs'), 'Array(Nullable(JSON))') AS `+"`docs`")
	require.Contains(t, query,
		`arrayMap(x -> ifNull(x, CAST('{}', 'JSON')), JSONExtract(JSONExtractString(_peerdb_data, 'docs_strict'), 'Array(Nullable(JSON))'))`+
			" AS `docs_strict`")
	require.Contains(t, query,
		`arrayMap(x -> ifNull(x, CAST('{}', 'JSON')), JSONExtract(JSONExtractString(_peerdb_data, 'docs_lower'), 'Array(Nullable(JSON))'))`+
			" AS `docs_lower`")
}

// TestBuildQueryNullableJSON checks the projection for native JSON columns.
// JSONExtractString yields `""` both for a SQL NULL and for a missing field, and casting `""` to JSON errors.
// Nullable(JSON) column has to route `""` to NULL.
// A non-nullable JSON column writes {} for it instead.
func TestBuildQueryNullableJSON(t *testing.T) {
	const (
		nullableProjection = `CAST(nullIf(JSONExtractString(_peerdb_data, 'payload'), ''), 'Nullable(JSON)') AS ` + "`payload`"
		nullableUpdate     = `CAST(nullIf(JSONExtractString(_peerdb_match_data, 'payload'), ''), 'Nullable(JSON)') AS ` + "`payload`"
		plainProjection    = `CAST(ifNull(nullIf(JSONExtractString(_peerdb_data, 'payload'), ''), '{}'), 'JSON') AS ` + "`payload`"
		plainUpdate        = `CAST(ifNull(nullIf(JSONExtractString(_peerdb_match_data, 'payload'), ''), '{}'), 'JSON') AS ` + "`payload`"
	)
	// ClickHouse 25.8 supports the native JSON type
	chVersion := &chproto.Version{Major: 25, Minor: 8}
	jsonEnabled := map[string]string{"PEERDB_CLICKHOUSE_ENABLE_JSON": "true"}

	newSchema := func(nullable bool) map[string]*protos.TableSchema {
		return map[string]*protos.TableSchema{"t1_dst": {
			TableIdentifier:   "src.t1",
			PrimaryKeyColumns: []string{"id"},
			System:            protos.TypeSystem_Q,
			NullableEnabled:   nullable,
			Columns: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindString), TypeModifier: -1},
				{Name: "payload", Type: string(types.QValueKindJSON), TypeModifier: -1, Nullable: nullable},
			},
		}}
	}
	newMapping := func(destinationType string) []*protos.TableMapping {
		mapping := &protos.TableMapping{
			SourceTableIdentifier:      "src.t1",
			DestinationTableIdentifier: "t1_dst",
		}
		if destinationType != "" {
			mapping.Columns = []*protos.ColumnSetting{{SourceName: "payload", DestinationType: destinationType}}
		}
		return []*protos.TableMapping{mapping}
	}
	build := func(t *testing.T, schema map[string]*protos.TableSchema, mappings []*protos.TableMapping,
		enablePrimaryUpdate bool, env map[string]string,
	) string {
		t.Helper()
		query, err := NewNormalizeQueryGenerator(
			"t1_dst", schema, mappings,
			1, 0,
			enablePrimaryUpdate, false,
			env, "_peerdb_raw_t1", chVersion, false, "", shared.InternalVersion_Latest, nil, protos.DBType_POSTGRES,
		).BuildQuery(t.Context())
		require.NoError(t, err)
		return query
	}

	t.Run("nullable JSON column via type mapping", func(t *testing.T) {
		query := build(t, newSchema(true), newMapping(""), false, jsonEnabled)
		require.Contains(t, query, nullableProjection)
		require.NotContains(t, query, "::JSON")
		// the classifier relies on Exec recognizing these casts
		require.True(t, peerdb_clickhouse.QueryCastsToJSON(query))
	})

	t.Run("nullable JSON column via type mapping with primary update", func(t *testing.T) {
		query := build(t, newSchema(true), newMapping(""), true, jsonEnabled)
		require.Contains(t, query, nullableProjection)
		require.Contains(t, query, nullableUpdate)
		require.NotContains(t, query, "::JSON")
	})

	t.Run("nullable JSON column via destination_type override", func(t *testing.T) {
		// JSON override on a nullable-enabled column is wrapped to Nullable(JSON), like the DDL does
		query := build(t, newSchema(true), newMapping("JSON"), true, nil)
		require.Contains(t, query, nullableProjection)
		require.Contains(t, query, nullableUpdate)
		require.NotContains(t, query, "Nullable(Nullable(")

		// an explicit Nullable(JSON) override is used as is
		query = build(t, newSchema(true), newMapping("Nullable(JSON)"), true, nil)
		require.Contains(t, query, nullableProjection)
		require.Contains(t, query, nullableUpdate)
		require.NotContains(t, query, "Nullable(Nullable(")

		// lowercase overrides, which ClickHouse stores as JSON, take the same projection
		for _, destinationType := range []string{"json", "Nullable(json)"} {
			query = build(t, newSchema(true), newMapping(destinationType), true, nil)
			require.Contains(t, query, nullableProjection, destinationType)
			require.Contains(t, query, nullableUpdate, destinationType)
		}
	})

	t.Run("non-nullable JSON column writes {} on empty", func(t *testing.T) {
		query := build(t, newSchema(false), newMapping(""), true, jsonEnabled)
		require.Contains(t, query, plainProjection)
		require.Contains(t, query, plainUpdate)
		require.NotContains(t, query, "Nullable(JSON)")
		require.True(t, peerdb_clickhouse.QueryCastsToJSON(query))

		for _, destinationType := range []string{"JSON", "json"} {
			query = build(t, newSchema(false), newMapping(destinationType), true, nil)
			require.Contains(t, query, plainProjection, destinationType)
			require.Contains(t, query, plainUpdate, destinationType)
			require.NotContains(t, query, "Nullable(JSON)", destinationType)
		}
	})
}

// TestBuildQueryAddedColumnDefault checks a column added with a source default takes that default when
// the raw row has no key for it: rows synced before the ADD COLUMN but normalized after it would otherwise
// write the type's zero value, and that newer version replaces the default on merge. An explicit value,
// even an empty one, still wins since its key is present.
func TestBuildQueryAddedColumnDefault(t *testing.T) {
	region := "'US'"
	start := "'13:14:15'"
	addedInBatchID := int64(5)
	newSchema := func(addedInBatchID *int64) map[string]*protos.TableSchema {
		return map[string]*protos.TableSchema{"t1_dst": {
			TableIdentifier:   "src.t1",
			PrimaryKeyColumns: []string{"id"},
			System:            protos.TypeSystem_Q,
			Columns: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt64), TypeModifier: -1},
				{
					Name: "Data_Region", Type: string(types.QValueKindString), TypeModifier: -1,
					DefaultExpr: &region, AddedInBatchId: addedInBatchID,
				},
				{
					Name: "start", Type: string(types.QValueKindTime), TypeModifier: -1,
					DefaultExpr: &start, AddedInBatchId: addedInBatchID,
				},
			},
		}}
	}
	mappings := []*protos.TableMapping{{
		SourceTableIdentifier:      "src.t1",
		DestinationTableIdentifier: "t1_dst",
		Columns:                    []*protos.ColumnSetting{{SourceName: "Data_Region", DestinationType: "LowCardinality(String)"}},
	}}
	build := func(t *testing.T, flags []string, addedInBatchID *int64, lastNormBatchID int64) string {
		t.Helper()
		query, err := NewNormalizeQueryGenerator(
			"t1_dst", newSchema(addedInBatchID), mappings,
			lastNormBatchID+4, lastNormBatchID,
			true, false,
			nil, "_peerdb_raw_t1", &chproto.Version{Major: 25, Minor: 8}, false, "", shared.InternalVersion_Latest, flags,
			protos.DBType_MYSQL,
		).BuildQuery(t.Context())
		require.NoError(t, err)
		return query
	}

	t.Run("string default", func(t *testing.T) {
		query := build(t, nil, &addedInBatchID, 4)
		require.Contains(t, query, "if(JSONHas(_peerdb_data, 'Data_Region'), "+
			"JSONExtract(_peerdb_data, 'Data_Region', 'LowCardinality(String)'), "+
			"CAST(materialize('US'), 'LowCardinality(String)')) AS `Data_Region`,")
		require.Contains(t, query, "if(JSONHas(_peerdb_match_data, 'Data_Region'), "+
			"JSONExtract(_peerdb_match_data, 'Data_Region', 'LowCardinality(String)'), "+
			"CAST(materialize('US'), 'LowCardinality(String)')) AS `Data_Region`,")
		require.Contains(t, query, "JSONExtract(_peerdb_data, 'id', 'Int64') AS `id`,")
		require.Equal(t, 2, strings.Count(query, "JSONHas("))
	})

	t.Run("time default with Time64", func(t *testing.T) {
		query := build(t, []string{shared.Flag_ClickHouseTime64Enabled}, &addedInBatchID, 4)
		require.Contains(t, query, "if(JSONHas(_peerdb_data, 'start'), "+
			"toTime64OrNull(JSONExtractString(_peerdb_data, 'start'), 6), CAST(materialize('13:14:15'), 'Time64(6)')) AS `start`,")
	})

	t.Run("time default without Time64 is not applied", func(t *testing.T) {
		// legacy DateTime64 time holds an offset from the epoch, which the literal does not describe
		query := build(t, nil, &addedInBatchID, 4)
		require.NotContains(t, query, "JSONHas(_peerdb_data, 'start')")
		require.NotContains(t, query, "13:14:15")
	})

	t.Run("default is only applied up to the batch that added the column", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			addedInBatchID  *int64
			lastNormBatchID int64
			jsonHasCount    int
		}{
			{"backlog before the adding batch", &addedInBatchID, 2, 2},
			{"adding batch is next", &addedInBatchID, 4, 2},
			{"adding batch already normalized", &addedInBatchID, 5, 0},
			{"adding batch unknown", nil, 0, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query := build(t, nil, tc.addedInBatchID, tc.lastNormBatchID)
				require.Equal(t, tc.jsonHasCount, strings.Count(query, "JSONHas("))
				if tc.jsonHasCount == 0 {
					require.Contains(t, query,
						"JSONExtract(_peerdb_data, 'Data_Region', 'LowCardinality(String)') AS `Data_Region`,")
					require.NotContains(t, query, "'US'")
				}
			})
		}
	})
}
