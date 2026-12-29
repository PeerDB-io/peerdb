package connmysql

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestBuildSelectedColumns(t *testing.T) {
	testCases := []struct {
		name                    string
		expectedSelectedColumns string
		cols                    []*protos.FieldDescription
		exclude                 []string
		version                 uint32
	}{
		{
			name: "no excluded columns, string enums",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "name", Type: string(types.QValueKindString)},
				{Name: "status", Type: string(types.QValueKindEnum)},
			},
			exclude:                 []string{},
			expectedSelectedColumns: "`id`, `name`, `status`",
		},
		{
			name: "one excluded column",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "name", Type: string(types.QValueKindString)},
			},
			exclude:                 []string{"name"},
			expectedSelectedColumns: "`id`",
		},
		{
			name: "uint16enum column is cast to unsigned",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "status", Type: string(types.QValueKindUint16Enum)},
			},
			exclude:                 []string{},
			expectedSelectedColumns: "`id`, CAST(`status` AS UNSIGNED) AS `status`",
		},
		{
			name: "uint64set column is cast to unsigned",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "perms", Type: string(types.QValueKindUint64Set)},
			},
			exclude:                 []string{},
			expectedSelectedColumns: "`id`, CAST(`perms` AS UNSIGNED) AS `perms`",
		},
		{
			name: "uint64set with exclude",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "perms", Type: string(types.QValueKindUint64Set)},
				{Name: "created_at", Type: string(types.QValueKindTimestamp)},
			},
			exclude:                 []string{"created_at"},
			expectedSelectedColumns: "`id`, CAST(`perms` AS UNSIGNED) AS `perms`",
		},
		{
			name: "string enum column is not cast",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "status", Type: string(types.QValueKindEnum)},
			},
			exclude:                 []string{},
			expectedSelectedColumns: "`id`, `status`",
		},
		{
			// INVISIBLE / GIPK columns are present in the fetched schema but omitted by
			// wildcard expansion; they must appear explicitly so snapshot pulls them.
			name: "invisible/gipk column is listed explicitly",
			cols: []*protos.FieldDescription{
				{Name: "my_row_id", Type: string(types.QValueKindUInt64)},
				{Name: "name", Type: string(types.QValueKindString)},
			},
			exclude:                 []string{},
			expectedSelectedColumns: "`my_row_id`, `name`",
		},
		{
			name: "uint16enum with exclude",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "status", Type: string(types.QValueKindUint16Enum)},
				{Name: "created_at", Type: string(types.QValueKindTimestamp)},
			},
			exclude:                 []string{"created_at"},
			expectedSelectedColumns: "`id`, CAST(`status` AS UNSIGNED) AS `status`",
		},
		{
			name: "string enum with exclude",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "status", Type: string(types.QValueKindEnum)},
				{Name: "created_at", Type: string(types.QValueKindTimestamp)},
			},
			exclude:                 []string{"created_at"},
			expectedSelectedColumns: "`id`, `status`",
		},
		{
			name: "float32 column is promoted to double",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "Ratio", Type: string(types.QValueKindFloat32)},
				{Name: "total", Type: string(types.QValueKindFloat64)},
			},
			exclude:                 []string{},
			version:                 shared.InternalVersion_MySQLSnapshotExactFloat,
			expectedSelectedColumns: "`id`, `Ratio` * 1e0 AS `Ratio`, `total`",
		},
		{
			name: "float32 column is read as is by older mirrors",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "Ratio", Type: string(types.QValueKindFloat32)},
			},
			exclude:                 []string{},
			version:                 shared.InternalVersion_MySQLSnapshotExactFloat - 1,
			expectedSelectedColumns: "`id`, `Ratio`",
		},
		{
			name: "float32 with exclude",
			cols: []*protos.FieldDescription{
				{Name: "id", Type: string(types.QValueKindInt32)},
				{Name: "Ratio", Type: string(types.QValueKindFloat32)},
			},
			exclude:                 []string{"Ratio"},
			version:                 shared.InternalVersion_MySQLSnapshotExactFloat,
			expectedSelectedColumns: "`id`",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			selectedColumns := buildSelectedColumns(tc.cols, tc.exclude, tc.version)
			if selectedColumns != tc.expectedSelectedColumns {
				t.Errorf("expected selected columns to be %s, but got %s", tc.expectedSelectedColumns, selectedColumns)
			}
		})
	}
}

func TestGetDefaultPartitionKeyForTables(t *testing.T) {
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}

	tableMapping := func(name string) *protos.TableMapping {
		return &protos.TableMapping{SourceTableIdentifier: name, DestinationTableIdentifier: name}
	}

	fieldDesc := func(name string, qkind types.QValueKind) *protos.FieldDescription {
		return &protos.FieldDescription{Name: name, Type: string(qkind)}
	}

	testCases := []struct {
		schemas       map[string]*protos.TableSchema
		expected      map[string]string
		name          string
		tableMappings []*protos.TableMapping
	}{
		{
			name:          "integer primary key is supported",
			tableMappings: []*protos.TableMapping{tableMapping("db.ints")},
			schemas: map[string]*protos.TableSchema{
				"db.ints": {
					PrimaryKeyColumns: []string{"id"},
					Columns:           []*protos.FieldDescription{fieldDesc("id", types.QValueKindInt64)},
				},
			},
			expected: map[string]string{"db.ints": "id"},
		},
		{
			name:          "timestamp primary key is supported",
			tableMappings: []*protos.TableMapping{tableMapping("db.ts")},
			schemas: map[string]*protos.TableSchema{
				"db.ts": {
					PrimaryKeyColumns: []string{"created_at"},
					Columns:           []*protos.FieldDescription{fieldDesc("created_at", types.QValueKindTimestamp)},
				},
			},
			expected: map[string]string{"db.ts": "created_at"},
		},
		{
			name:          "string primary key is supported",
			tableMappings: []*protos.TableMapping{tableMapping("db.uuidpk")},
			schemas: map[string]*protos.TableSchema{
				"db.uuidpk": {
					PrimaryKeyColumns: []string{"id"},
					Columns:           []*protos.FieldDescription{fieldDesc("id", types.QValueKindString)},
				},
			},
			expected: map[string]string{"db.uuidpk": "id"},
		},
		{
			name:          "composite primary key with valid first column",
			tableMappings: []*protos.TableMapping{tableMapping("db.composite")},
			schemas: map[string]*protos.TableSchema{
				"db.composite": {
					PrimaryKeyColumns: []string{"id", "created_at"},
					Columns: []*protos.FieldDescription{
						fieldDesc("id", types.QValueKindInt32),
						fieldDesc("created_at", types.QValueKindTimestamp),
					},
				},
			},
			expected: map[string]string{"db.composite": "id"},
		},
		{
			name:          "composite primary key with invalid first column",
			tableMappings: []*protos.TableMapping{tableMapping("db.composite2")},
			schemas: map[string]*protos.TableSchema{
				"db.composite2": {
					PrimaryKeyColumns: []string{"data", "id"},
					Columns: []*protos.FieldDescription{
						fieldDesc("data", types.QValueKindBytes),
						fieldDesc("id", types.QValueKindInt32),
					},
				},
			},
			expected: map[string]string{},
		},
		{
			name:          "no primary key",
			tableMappings: []*protos.TableMapping{tableMapping("db.nopk")},
			schemas: map[string]*protos.TableSchema{
				"db.nopk": {
					PrimaryKeyColumns: nil,
					Columns:           []*protos.FieldDescription{fieldDesc("id", types.QValueKindInt64)},
				},
			},
			expected: map[string]string{},
		},
		{
			name: "multiple table schemas",
			tableMappings: []*protos.TableMapping{
				tableMapping("db.a"),
				tableMapping("db.b"),
				tableMapping("db.c"),
				tableMapping("db.d"),
			},
			schemas: map[string]*protos.TableSchema{
				"db.a": {
					PrimaryKeyColumns: []string{"id"},
					Columns:           []*protos.FieldDescription{fieldDesc("id", types.QValueKindInt16)},
				},
				"db.b": {
					PrimaryKeyColumns: []string{"uuid"},
					Columns: []*protos.FieldDescription{
						fieldDesc("uuid", types.QValueKindString),
					},
				},
				"db.c": {
					PrimaryKeyColumns: []string{"date"},
					Columns:           []*protos.FieldDescription{fieldDesc("date", types.QValueKindDate)},
				},
				"db.d": {
					PrimaryKeyColumns: []string{"float"},
					Columns: []*protos.FieldDescription{
						fieldDesc("bad", types.QValueKindArrayFloat32),
					},
				},
			},
			expected: map[string]string{"db.a": "id", "db.b": "uuid", "db.c": "date"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			output, err := c.GetDefaultPartitionKeyForTables(context.Background(), &protos.GetDefaultPartitionKeyForTablesInput{
				TableMappings:      tc.tableMappings,
				TableSchemaMapping: tc.schemas,
			})
			require.NoError(t, err)
			require.NotNil(t, output)
			require.Equal(t, tc.expected, output.TableDefaultPartitionKeyMapping)
		})
	}
}
