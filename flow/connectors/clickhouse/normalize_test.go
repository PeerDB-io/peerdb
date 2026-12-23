package connclickhouse

import (
	"testing"

	chproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	peerdb_clickhouse "github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func Test_GetOrderByColumns_WithColMap_AndOrdering(t *testing.T) {
	sourceColumns := []*protos.FieldDescription{
		{
			Name: "my id",
			Type: string(types.QValueKindInt32),
		},
		{
			Name:     "name",
			Type:     string(types.QValueKindString),
			Nullable: true,
		},
	}

	tableMappingForTest := &protos.TableMapping{
		SourceTableIdentifier:      "test_table",
		DestinationTableIdentifier: "test_table_ch",
		Columns: []*protos.ColumnSetting{
			{
				SourceName:      "my id",
				DestinationName: "my id",
				Ordering:        1,
			},
			{
				SourceName:      "name",
				DestinationName: "name",
				Ordering:        2,
			},
		},
	}

	sourcePkeys := []string{"my id", "name"}
	colNameMap := map[string]string{
		"my id": "my id",
		"name":  "name",
	}

	nullableKeyFn := buildIsNullableKeyFn(tableMappingForTest, sourceColumns, true)

	expected := []string{"`my id`", "`name`"}
	actual, allowNullableKey := getOrderedOrderByColumns(tableMappingForTest, colNameMap, sourcePkeys, nullableKeyFn)

	if len(expected) != len(actual) {
		t.Fatalf("Expected %v, got %v", expected, actual)
	}

	for i := range expected {
		if expected[i] != actual[i] {
			t.Fatalf("Expected %v, got %v", expected, actual)
		}
	}

	// nullable field exists and enabled at schema level
	require.True(t, allowNullableKey)
}

func Test_GetOrderByColumns_NoOrdering_NoColMap(t *testing.T) {
	sourceColumns := []*protos.FieldDescription{
		{
			Name:     "my id",
			Type:     string(types.QValueKindInt32),
			Nullable: true,
		},
		{
			Name: "name",
			Type: string(types.QValueKindString),
		},
	}

	tableMappingForTest := &protos.TableMapping{
		SourceTableIdentifier:      "test_table",
		DestinationTableIdentifier: "test_table_ch",
		Columns: []*protos.ColumnSetting{
			{
				SourceName:      "my id",
				DestinationName: "my id",
				NullableEnabled: true,
			},
			{
				SourceName:      "name",
				DestinationName: "name",
			},
		},
	}

	nullableKeyFn := buildIsNullableKeyFn(tableMappingForTest, sourceColumns, false)

	sourcePkeys := []string{"my id"}
	expected := []string{"`my id`"}
	actual, allowNullableKey := getOrderedOrderByColumns(tableMappingForTest, nil, sourcePkeys, nullableKeyFn)

	if len(expected) != len(actual) {
		t.Fatalf("Expected %v, got %v", expected, actual)
	}

	for i := range expected {
		if expected[i] != actual[i] {
			t.Fatalf("Expected %v, got %v", expected, actual)
		}
	}

	// nullable field exists and enabled at column level
	require.True(t, allowNullableKey)
}

func Test_GetOrderByColumns_WithColMap_NoOrdering(t *testing.T) {
	sourceColumns := []*protos.FieldDescription{
		{
			Name: "my id",
			Type: string(types.QValueKindInt32),
		},
		{
			Name: "name",
			Type: string(types.QValueKindString),
		},
	}

	tableMappingForTest := &protos.TableMapping{
		SourceTableIdentifier:      "test_table",
		DestinationTableIdentifier: "test_table_ch",
		Columns: []*protos.ColumnSetting{
			{
				SourceName:      "my id",
				DestinationName: "my id",
			},
			{
				SourceName:      "name",
				DestinationName: "name",
			},
		},
	}

	nullableKeyFn := buildIsNullableKeyFn(tableMappingForTest, sourceColumns, true)

	sourcePkeys := []string{"my id", "name"}
	colNameMap := map[string]string{
		"my id": "my id destination",
		"name":  "name",
	}
	expected := []string{"`my id destination`", "`name`"}
	actual, allowNullableKey := getOrderedOrderByColumns(tableMappingForTest, colNameMap, sourcePkeys, nullableKeyFn)

	if len(expected) != len(actual) {
		t.Fatalf("Expected %v, got %v", expected, actual)
	}

	for i := range expected {
		if expected[i] != actual[i] {
			t.Fatalf("Expected %v, got %v", expected, actual)
		}
	}

	// nullable enabled but not exists
	require.False(t, allowNullableKey)
}

func Test_GetOrderByColumns_NoColMap_WithOrdering(t *testing.T) {
	sourceColumns := []*protos.FieldDescription{
		{
			Name: "my id",
			Type: string(types.QValueKindInt32),
		},
		{
			Name:     "name",
			Type:     string(types.QValueKindString),
			Nullable: true,
		},
	}

	tableMappingForTest := &protos.TableMapping{
		SourceTableIdentifier:      "test_table",
		DestinationTableIdentifier: "test_table_ch",
		Columns: []*protos.ColumnSetting{
			{
				SourceName:      "my id",
				DestinationName: "my id",
				Ordering:        1,
			},
			{
				SourceName:      "name",
				DestinationName: "name",
				Ordering:        2,
			},
		},
	}

	nullableKeyFn := buildIsNullableKeyFn(tableMappingForTest, sourceColumns, false)

	sourcePkeys := []string{"my id", "name"}
	expected := []string{"`my id`", "`name`"}
	actual, allowNullableKey := getOrderedOrderByColumns(tableMappingForTest, nil, sourcePkeys, nullableKeyFn)

	if len(expected) != len(actual) {
		t.Fatalf("Expected %v, got %v", expected, actual)
	}

	for i := range expected {
		if expected[i] != actual[i] {
			t.Fatalf("Expected %v, got %v", expected, actual)
		}
	}

	// nullable field exists but not enabled
	require.False(t, allowNullableKey)
}

func TestBuildQuery_Basic(t *testing.T) {
	ctx := t.Context()
	tableName := "my_table"
	rawTableName := "raw_my_table"
	endBatchID := int64(10)
	lastNormBatchID := int64(5)
	enablePrimaryUpdate := false
	sourceSchemaAsDestinationColumn := false
	env := map[string]string{}

	// Table schema with two columns
	tableSchema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64)},
			{Name: "name", Type: string(types.QValueKindString)},
		},
		NullableEnabled: false,
	}
	tableNameSchemaMapping := map[string]*protos.TableSchema{
		tableName: tableSchema,
	}

	tableMappings := []*protos.TableMapping{
		{
			SourceTableIdentifier:      "public.my_table",
			DestinationTableIdentifier: tableName,
		},
	}

	g := NewNormalizeQueryGenerator(
		tableName,
		tableNameSchemaMapping,
		tableMappings,
		endBatchID,
		lastNormBatchID,
		enablePrimaryUpdate,
		sourceSchemaAsDestinationColumn,
		env,
		rawTableName,
		nil,
		false,
		"",
		shared.InternalVersion_Latest,
		nil,
		protos.DBType_POSTGRES,
	)

	query, err := g.BuildQuery(ctx)
	require.NoError(t, err)
	require.Contains(t, query, "INSERT INTO")
	require.Contains(t, query, "SELECT")
	require.Contains(t, query, "JSONExtract(_peerdb_data, 'id', 'Int64') AS `id`")
	require.Contains(t, query, "JSONExtract(_peerdb_data, 'name', 'String') AS `name`")
	require.Contains(t, query, "FROM `raw_my_table`")
	require.Contains(t, query, "_peerdb_batch_id > 5 AND _peerdb_batch_id <= 10")
	require.Contains(t, query, "_peerdb_destination_table_name = 'my_table'")
}

func TestBuildQuery_WithPrimaryUpdate(t *testing.T) {
	ctx := t.Context()
	tableName := "my_table"
	rawTableName := "raw_my_table"
	endBatchID := int64(10)
	lastNormBatchID := int64(5)
	enablePrimaryUpdate := true
	sourceSchemaAsDestinationColumn := false
	env := map[string]string{}

	tableSchema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64)},
		},
		NullableEnabled: false,
	}
	tableNameSchemaMapping := map[string]*protos.TableSchema{
		tableName: tableSchema,
	}

	tableMappings := []*protos.TableMapping{
		{
			SourceTableIdentifier:      "public.my_table",
			DestinationTableIdentifier: tableName,
		},
	}

	g := NewNormalizeQueryGenerator(
		tableName,
		tableNameSchemaMapping,
		tableMappings,
		endBatchID,
		lastNormBatchID,
		enablePrimaryUpdate,
		sourceSchemaAsDestinationColumn,
		env,
		rawTableName,
		nil,
		false,
		"",
		shared.InternalVersion_Latest,
		nil,
		protos.DBType_POSTGRES,
	)

	query, err := g.BuildQuery(ctx)
	require.NoError(t, err)
	require.Contains(t, query, "UNION ALL SELECT")
	require.Contains(t, query, "JSONExtract(_peerdb_match_data, 'id', 'Int64') AS `id`")
	require.Contains(t, query, "_peerdb_match_data != '' AND _peerdb_match_data != '{}'")
	require.Contains(t, query, "_peerdb_record_type = 1")
}

func TestBuildQuery_WithSourceSchemaAsDestinationColumn(t *testing.T) {
	ctx := t.Context()
	tableName := "my_table"
	rawTableName := "raw_my_table"
	endBatchID := int64(10)
	lastNormBatchID := int64(5)
	enablePrimaryUpdate := false
	sourceSchemaAsDestinationColumn := true
	env := map[string]string{}

	tableSchema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64)},
		},
		NullableEnabled: false,
	}
	tableNameSchemaMapping := map[string]*protos.TableSchema{
		tableName: tableSchema,
	}

	tableMappings := []*protos.TableMapping{
		{
			SourceTableIdentifier:      "public.my_table",
			DestinationTableIdentifier: tableName,
		},
	}

	g := NewNormalizeQueryGenerator(
		tableName,
		tableNameSchemaMapping,
		tableMappings,
		endBatchID,
		lastNormBatchID,
		enablePrimaryUpdate,
		sourceSchemaAsDestinationColumn,
		env,
		rawTableName,
		nil,
		true,
		"",
		shared.InternalVersion_Latest,
		nil,
		protos.DBType_POSTGRES,
	)

	query, err := g.BuildQuery(ctx)
	require.NoError(t, err)
	require.Contains(t, query, " AS `_peerdb_source_schema`")
	require.Contains(t, query, "parallel_distributed_insert_select=0")
}

func TestGetOrderedPartitionByColumns(t *testing.T) {
	sourceColumns := []*protos.FieldDescription{
		{
			Name: "col1",
			Type: string(types.QValueKindInt32),
		},
		{
			Name:     "col2",
			Type:     string(types.QValueKindString),
			Nullable: true,
		},
		{
			Name: "col3",
			Type: string(types.QValueKindBoolean),
		},
	}

	tableMapping := &protos.TableMapping{
		SourceTableIdentifier:      "test_table",
		DestinationTableIdentifier: "test_table_ch",
		Columns: []*protos.ColumnSetting{
			{
				SourceName:      "col1",
				DestinationName: "col1",
				Partitioning:    1,
			},
			{
				SourceName:      "col2",
				DestinationName: "col2",
				Partitioning:    2,
				NullableEnabled: true,
			},
			{
				SourceName:      "col3",
				DestinationName: "col3",
				Partitioning:    0, // Not partitioned
			},
		},
	}

	colNameMap := map[string]string{
		"col1": "column_one",
		"col2": "column_two",
	}

	nullableKeyFn := buildIsNullableKeyFn(tableMapping, sourceColumns, false)

	expected := []string{"`column_one`", "`column_two`"}
	actual, hasNullablePartitionKeys := getOrderedPartitionByColumns(tableMapping, colNameMap, nullableKeyFn)

	require.Equal(t, expected, actual)

	require.True(t, hasNullablePartitionKeys)
}

func TestGenerateCreateTableSQLForNormalizedTable(t *testing.T) {
	tableIdentifier := "tbl"
	tableSchema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64)},
			{Name: "col", Type: string(types.QValueKindString)},
		},
		PrimaryKeyColumns: []string{"id"},
	}

	tests := []struct {
		chVersion   *chproto.Version
		name        string
		contains    []string
		notContains []string
		isResync    bool
	}{
		{
			name:      "basic non-resync 'create table if not exists' test",
			chVersion: &chproto.Version{Major: 25, Minor: 8, Patch: 0},
			isResync:  false,
			contains: []string{
				"CREATE TABLE IF NOT EXISTS `tbl`",
				"`id` Int64",
				"`col` String",
				"`_peerdb_is_deleted` UInt8",
				"`_peerdb_version` UInt64",
				"ENGINE = ReplacingMergeTree(`_peerdb_version`)",
				"PRIMARY KEY (`id`) ORDER BY (`id`)",
			},
			notContains: []string{"max_table_size_to_drop"},
		},
		{
			name:      "basic resync 'create or replace table' test",
			chVersion: &chproto.Version{Major: 25, Minor: 8, Patch: 0},
			isResync:  true,
			contains: []string{
				"CREATE OR REPLACE TABLE `tbl`",
				"`id` Int64",
				"`col` String",
				"`_peerdb_is_deleted` UInt8",
				"`_peerdb_version` UInt64",
				"ENGINE = ReplacingMergeTree(`_peerdb_version`)",
				"SETTINGS max_table_size_to_drop=0",
				"PRIMARY KEY (`id`) ORDER BY (`id`)",
			},
		},
		{
			name:        "resync on old CH version omits max_table_size_to_drop",
			chVersion:   &chproto.Version{Major: 23, Minor: 11, Patch: 0},
			isResync:    true,
			contains:    []string{"CREATE OR REPLACE TABLE `tbl`"},
			notContains: []string{"max_table_size_to_drop"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c := &ClickHouseConnector{
				Config:    &protos.ClickhouseConfig{Database: "db"},
				chVersion: tc.chVersion,
			}
			config := &protos.SetupNormalizedTableBatchInput{
				Env: map[string]string{"PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN": "false"},
				TableMappings: []*protos.TableMapping{
					{
						SourceTableIdentifier:      tableIdentifier,
						DestinationTableIdentifier: tableIdentifier,
					},
				},
				IsResync: tc.isResync,
			}

			result, err := c.generateCreateTableSQLForNormalizedTable(ctx, config, tableIdentifier, tableSchema, tc.chVersion, nil,
				protos.DBType_DBTYPE_UNKNOWN)
			require.NoError(t, err)
			require.Len(t, result, 1)
			sql := result[0]
			for _, contain := range tc.contains {
				require.Contains(t, sql, contain)
			}
			for _, notContain := range tc.notContains {
				require.NotContains(t, sql, notContain)
			}
		})
	}
}

func TestGenerateCreateTableSQLForNormalizedTableRawSQLSettings(t *testing.T) {
	tableIdentifier := "tbl"
	tableSchema := &protos.TableSchema{
		Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64)},
			{Name: "doc", Type: string(types.QValueKindJSON)},
		},
		PrimaryKeyColumns: []string{"id"},
	}
	chVersion := &chproto.Version{Major: 25, Minor: 8, Patch: 0}

	generate := func(t *testing.T, cluster string, tableMapping *protos.TableMapping) ([]string, error) {
		t.Helper()
		tableMapping.SourceTableIdentifier = tableIdentifier
		tableMapping.DestinationTableIdentifier = tableIdentifier
		c := &ClickHouseConnector{
			Config:    &protos.ClickhouseConfig{Database: "db", Cluster: cluster},
			chVersion: chVersion,
		}
		config := &protos.SetupNormalizedTableBatchInput{
			Env:           map[string]string{"PEERDB_SOURCE_SCHEMA_AS_DESTINATION_COLUMN": "false"},
			TableMappings: []*protos.TableMapping{tableMapping},
		}
		return c.generateCreateTableSQLForNormalizedTable(t.Context(), config, tableIdentifier, tableSchema, chVersion, nil,
			protos.DBType_DBTYPE_UNKNOWN)
	}

	t.Run("valid settings are written as is", func(t *testing.T) {
		result, err := generate(t, "cluster", &protos.TableMapping{
			Columns:         []*protos.ColumnSetting{{SourceName: "doc", DestinationType: "Nullable(String)"}},
			PartitionByExpr: "id % 4",
			ShardingKey:     "cityHash64(id)",
		})
		require.NoError(t, err)
		require.Len(t, result, 2)
		require.Contains(t, result[0], "`doc` Nullable(String),")
		require.Contains(t, result[0], "PARTITION BY (id % 4)")
		require.Contains(t, result[1], ",(cityHash64(id)))")
	})

	for _, tc := range []struct {
		name         string
		tableMapping *protos.TableMapping
		wantErr      string
	}{
		{
			name:    "column type with extra column",
			wantErr: "column doc: invalid column type",
			tableMapping: &protos.TableMapping{Columns: []*protos.ColumnSetting{
				{SourceName: "doc", DestinationType: "JSON, extra String DEFAULT 'x'"},
			}},
		},
		{
			name:    "column type with column option",
			wantErr: "column doc: invalid column type",
			tableMapping: &protos.TableMapping{Columns: []*protos.ColumnSetting{
				{SourceName: "doc", DestinationType: "Nullable(String)DEFAULT(hostName())"},
			}},
		},
		{
			name:         "partition expression closing the clause",
			tableMapping: &protos.TableMapping{PartitionByExpr: "id) SETTINGS index_granularity = 1 --"},
			wantErr:      "partition_by_expr: invalid expression",
		},
		{
			name:         "sharding key with a string literal",
			tableMapping: &protos.TableMapping{ShardingKey: "rand(), 'policy'"},
			wantErr:      "sharding_key: invalid expression",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := generate(t, "cluster", tc.tableMapping)
			require.ErrorContains(t, err, tc.wantErr)
			var tableCreationErr *exceptions.ClickHouseNormalizedTableCreationError
			require.ErrorAs(t, err, &tableCreationErr)
			require.Equal(t, tableIdentifier, tableCreationErr.DestinationTable)
			var fragmentErr *peerdb_clickhouse.InvalidFragmentError
			require.ErrorAs(t, err, &fragmentErr)
		})
	}
}

func TestResolveClickHouseColumnType(t *testing.T) {
	nullableInt := &protos.FieldDescription{Name: "id", Type: string(types.QValueKindInt64), Nullable: true}
	notNullInt := &protos.FieldDescription{Name: "id", Type: string(types.QValueKindInt64)}
	nullableArray := &protos.FieldDescription{Name: "tags", Type: string(types.QValueKindArrayString), Nullable: true}

	testCases := []struct {
		name                 string
		column               *protos.FieldDescription
		colSetting           *protos.ColumnSetting
		tableNullableEnabled bool
		expected             string
	}{
		{name: "no setting", column: nullableInt, expected: "Int64"},
		{name: "no setting, table nullable", column: nullableInt, tableNullableEnabled: true, expected: "Nullable(Int64)"},
		{
			name:       "no destination type, column nullable",
			column:     nullableInt,
			colSetting: &protos.ColumnSetting{SourceName: "id", NullableEnabled: true},
			expected:   "Nullable(Int64)",
		},
		{
			name:       "destination type, not nullable",
			column:     nullableInt,
			colSetting: &protos.ColumnSetting{SourceName: "id", DestinationType: "UInt64"},
			expected:   "UInt64",
		},
		{
			name:                 "destination type, table nullable",
			column:               nullableInt,
			colSetting:           &protos.ColumnSetting{SourceName: "id", DestinationType: "UInt64"},
			tableNullableEnabled: true,
			expected:             "Nullable(UInt64)",
		},
		{
			name:       "destination type, column nullable",
			column:     nullableInt,
			colSetting: &protos.ColumnSetting{SourceName: "id", DestinationType: "UInt64", NullableEnabled: true},
			expected:   "Nullable(UInt64)",
		},
		{
			name:       "destination type already nullable",
			column:     nullableInt,
			colSetting: &protos.ColumnSetting{SourceName: "id", DestinationType: "Nullable(UInt64)", NullableEnabled: true},
			expected:   "Nullable(UInt64)",
		},
		{
			name:       "destination type, source column not nullable",
			column:     notNullInt,
			colSetting: &protos.ColumnSetting{SourceName: "id", DestinationType: "UInt64", NullableEnabled: true},
			expected:   "UInt64",
		},
		{
			name:       "destination type, array column",
			column:     nullableArray,
			colSetting: &protos.ColumnSetting{SourceName: "tags", DestinationType: "Array(LowCardinality(String))", NullableEnabled: true},
			expected:   "Array(LowCardinality(String))",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			actual, err := resolveClickHouseColumnType(t.Context(), tc.column, tc.colSetting, tc.tableNullableEnabled,
				nil, nil, nil, shared.InternalVersion_Latest, protos.DBType_POSTGRES)
			require.NoError(t, err)
			require.Equal(t, tc.expected, actual)
		})
	}
}
