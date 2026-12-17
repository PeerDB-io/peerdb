//go:build tilt

package connpostgres

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

type testCase struct {
	name                  string
	config                *protos.QRepConfig
	last                  *protos.QRepPartition
	expectedNumPartitions int
	wantErr               bool
}

func newTestCaseForNumRows(schema string, name string, rows uint32, expectedNum int) *testCase {
	schemaQualifiedTable := schema + ".test"
	query := fmt.Sprintf(
		`SELECT * FROM %s WHERE "from" >= {{.start}} AND "from" < {{.end}}`,
		schemaQualifiedTable)
	return &testCase{
		name: name,
		config: &protos.QRepConfig{
			FlowJobName:         "test_flow_job",
			NumRowsPerPartition: rows,
			Query:               query,
			WatermarkTable:      schemaQualifiedTable,
			WatermarkColumn:     "from",
			InitialCopyOnly:     true,
		},
		expectedNumPartitions: expectedNum,
	}
}

func newTestCaseForNumRowsWithNulls(schema string, name string, rows uint32, expectedNum int) *testCase {
	tc := newTestCaseForNumRows(schema, name, rows, expectedNum)
	tc.config.AddNullPartition = true
	return tc
}

func setupTestSchema(t *testing.T) (string, *pgx.Conn, string) {
	t.Helper()
	catalogConnStr := internal.GetCatalogConnectionStringFromEnv(t.Context())

	config, err := pgx.ParseConfig(catalogConnStr)
	if err != nil {
		t.Fatalf("Failed to parse config: %v", err)
	}

	tunnel, err := utils.NewSSHTunnel(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to create tunnel: %v", err)
	}
	t.Cleanup(func() { tunnel.Close() })

	conn, err := NewPostgresConnFromConfig(t.Context(), config, "", nil, nil, tunnel)
	if err != nil {
		t.Fatalf("Failed to create connection: %v", err)
	}
	t.Cleanup(func() { conn.Close(t.Context()) })

	schemaName := "test_" + strings.ToLower(common.RandomString(8))

	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE SCHEMA %s;`, schemaName))
	if err != nil {
		t.Fatalf("Failed to create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := conn.Exec(t.Context(), fmt.Sprintf(`DROP SCHEMA %s CASCADE;`, schemaName)); err != nil {
			t.Logf("Failed to drop schema: %v", err)
		}
	})

	return schemaName, conn, catalogConnStr
}

func setupTestSchemaAndTable(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	schemaName, conn, _ := setupTestSchema(t)

	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s.test (
			id SERIAL PRIMARY KEY,
			value INT NOT NULL,
			"from" TIMESTAMP
		)
	`, schemaName))
	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	return schemaName, conn
}

func TestGetQRepPartitions(t *testing.T) {
	t.Parallel()
	schemaName, conn := setupTestSchemaAndTable(t)

	// from 2010 Jan 1 10:00 AM UTC to 2010 Jan 30 10:00 AM UTC
	numRows := prepareTestData(t, conn, schemaName, false)

	// Define the test cases
	testCases := []*testCase{
		newTestCaseForNumRows(
			schemaName,
			"ensure all rows are in 1 partition if num_rows_per_partition is size of table",
			uint32(numRows),
			1,
		),
		newTestCaseForNumRows(
			schemaName,
			"ensure all rows are in 2 partitions if num_rows_per_partition is half the size of table",
			uint32(numRows)/2,
			2,
		),
		newTestCaseForNumRows(
			schemaName,
			"ensure all rows are in 3 partitions if num_rows_per_partition is 1/3 the size of table",
			uint32(numRows)/3,
			3,
		),
		// 30 rows / 7 rows per partition = DivCeil(30, 7) = 5 partitions
		newTestCaseForNumRows(
			schemaName,
			"ensure all rows are in 5 partitions if num_rows_per_partition is 1/4 the size of table",
			uint32(numRows)/4,
			5,
		),
	}

	c := &PostgresConnector{
		conn:   conn,
		logger: log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testGetQRepPartitions"))),
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.GetQRepPartitions(t.Context(), tc.config, tc.last)
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetQRepPartitions() error = %v, wantErr %v", err, tc.wantErr)
			}

			if tc.wantErr {
				return
			}

			expected := tc.expectedNumPartitions
			assert.Len(t, got, expected)
		})
	}

	t.Run("custom key with num_partitions_override gets equal row counts", func(t *testing.T) {
		// widen the id range so that equal value ranges would not hold equal row counts
		_, err := conn.Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s.test (id, value) VALUES (300, 0)`, schemaName))
		require.NoError(t, err)

		partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
			FlowJobName:           "test_flow_job",
			NumRowsPerPartition:   uint32(numRows),
			NumPartitionsOverride: 3,
			WatermarkTable:        schemaName + ".test",
			WatermarkColumn:       "id",
		}, nil)
		require.NoError(t, err)

		ranges := make([][2]int64, 0, len(partitions))
		for _, p := range partitions {
			r := p.Range.GetIntRange()
			ranges = append(ranges, [2]int64{r.Start, r.End})
		}
		require.Equal(t, [][2]int64{{1, 11}, {12, 21}, {22, 300}}, ranges)
	})
}

func TestGetQRepPartitionsWithNulls(t *testing.T) {
	t.Parallel()
	schemaName, conn := setupTestSchemaAndTable(t)

	// 30 non-null rows + 12 null rows = 42 total
	numRows := prepareTestData(t, conn, schemaName, true)

	testCases := []*testCase{
		newTestCaseForNumRowsWithNulls(
			schemaName,
			"1 data partition + 1 null partition",
			uint32(numRows),
			2,
		),
		newTestCaseForNumRowsWithNulls(
			schemaName,
			"2 data partitions + 1 null partition",
			uint32(numRows)/2,
			3,
		),
		newTestCaseForNumRowsWithNulls(
			schemaName,
			"3 data partitions + 1 null partition",
			uint32(numRows)/3,
			4,
		),
		// NTILE(5) groups 12 nulls into the last bucket along with some timestamps,
		// producing 4 distinct timestamp ranges + 1 explicit null partition = 5 total
		newTestCaseForNumRowsWithNulls(
			schemaName,
			"4 data partitions + 1 null partition when 1/4 table size",
			uint32(numRows)/4,
			5,
		),
	}

	c := &PostgresConnector{
		conn:   conn,
		logger: log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testGetQRepPartitionsWithNulls"))),
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.GetQRepPartitions(t.Context(), tc.config, tc.last)
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetQRepPartitions() error = %v, wantErr %v", err, tc.wantErr)
			}

			if tc.wantErr {
				return
			}

			assert.Len(t, got, tc.expectedNumPartitions)
		})
	}
}

func TestCTIDPartitioningOnTable(t *testing.T) {
	t.Parallel()
	schemaName, conn := setupTestSchemaAndTable(t)
	table := schemaName + ".test"

	const numRows = 20000
	_, err := conn.Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO %s (value, "from") SELECT i, now() FROM generate_series(1, %d) i`, table, numRows))
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "ANALYZE "+table)
	require.NoError(t, err)

	var totalBlocks uint32
	require.NoError(t, conn.QueryRow(t.Context(),
		"SELECT pg_relation_size($1::regclass) / current_setting('block_size')::int", table).Scan(&totalBlocks))
	require.Greater(t, totalBlocks, uint32(4))

	c := &PostgresConnector{
		conn:   conn,
		logger: log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testCTIDTable"))),
	}
	for _, tc := range []struct {
		name                  string
		numRowsPerPartition   uint32
		numPartitionsOverride uint32
	}{
		{name: "partition count from row estimate", numRowsPerPartition: numRows / 4},
		{name: "partition count from override", numRowsPerPartition: numRows, numPartitionsOverride: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
				FlowJobName:           "test_ctid_table",
				NumRowsPerPartition:   tc.numRowsPerPartition,
				NumPartitionsOverride: tc.numPartitionsOverride,
				WatermarkTable:        table,
				WatermarkColumn:       "ctid",
			}, nil)
			require.NoError(t, err)

			ranges := make([]*protos.TIDPartitionRange, 0, len(partitions))
			for _, p := range partitions {
				ranges = append(ranges, p.Range.GetTidRange())
			}
			expected := make([]*protos.TIDPartitionRange, 0, 4)
			for i := range uint32(4) {
				expected = append(expected, &protos.TIDPartitionRange{
					Start: &protos.TID{BlockNumber: i * totalBlocks / 4, OffsetNumber: 0},
					End:   &protos.TID{BlockNumber: (i+1)*totalBlocks/4 - 1, OffsetNumber: math.MaxUint16},
				})
			}
			require.Equal(t, expected, ranges)
		})
	}
}

func TestCTIDPartitioningOnPartitionedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, connStr := setupTestSchema(t)

	parentTable := schemaName + ".partitioned_test"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			partition_key INT NOT NULL,
			value TEXT,
			PRIMARY KEY (partition_key, id)
		) PARTITION BY RANGE (partition_key)
	`, parentTable))
	if err != nil {
		t.Fatalf("Failed to create partitioned table: %v", err)
	}

	rowsPerPartition := 25
	numChildTables := 4
	childTables := make([]string, numChildTables)

	for i := range numChildTables {
		childTables[i] = fmt.Sprintf("%s.child_%d", schemaName, i)
		lo := i * rowsPerPartition
		hi := (i + 1) * rowsPerPartition
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
			childTables[i], parentTable, lo, hi))
		if err != nil {
			t.Fatalf("Failed to create child partition %d: %v", i, err)
		}
	}

	for i := range numChildTables {
		for j := range rowsPerPartition {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (partition_key, value) VALUES ($1, $2)`, parentTable),
				i*rowsPerPartition+j, fmt.Sprintf("val_%d_%d", i, j))
			if err != nil {
				t.Fatalf("Failed to insert row: %v", err)
			}
		}
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testCTIDPartitioned"))),
	}
	query := fmt.Sprintf(`SELECT * FROM %s WHERE ctid BETWEEN {{.start}} AND {{.end}}`, parentTable)
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_partitioned",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 8,
		Query:                 query,
		WatermarkTable:        parentTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, partitions)

	childTableCounts := make(map[string]int)
	for _, p := range partitions {
		require.Nil(t, p.Range)
		require.NotEmpty(t, p.ChildTableRanges)
		for _, ctr := range p.ChildTableRanges {
			require.NotEmpty(t, ctr.Table)
			childTableCounts[ctr.Table]++
		}
	}

	require.Len(t, childTableCounts, numChildTables)
	for _, child := range childTables {
		require.Positive(t, childTableCounts[child], "child %s should appear in at least one partition", child)
	}
}

func TestCTIDPartitioningOnMultiLevelPartitionedTable(t *testing.T) {
	t.Parallel()
	_, conn, connStr := setupTestSchema(t)

	// Use a mixed-case schema name as well to verify OID-based lookups work
	// for both schema and table identifiers (to_regclass lowercases unquoted identifiers).
	schemaName := "Test_" + common.RandomString(8)
	schemaNameDDL := `"` + schemaName + `"`
	_, err := conn.Exec(t.Context(), `CREATE SCHEMA `+schemaNameDDL)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(t.Context(), `DROP SCHEMA `+schemaNameDDL+` CASCADE`); err != nil {
			t.Logf("Failed to drop schema: %v", err)
		}
	})

	// Mixed-case names to verify OID-based lookups work (to_regclass lowercases unquoted identifiers).
	// rootTable is the unquoted form passed to PeerDB; rootTableDDL is the quoted form for SQL DDL.
	rootTable := schemaName + ".MultiLevel"
	rootTableDDL := schemaNameDDL + `."MultiLevel"`
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			region INT NOT NULL,
			category INT NOT NULL,
			value TEXT,
			PRIMARY KEY (region, category, id)
		) PARTITION BY RANGE (region)
	`, rootTableDDL))
	require.NoError(t, err)

	rowsPerPartition := 20
	numMidLevelTables := 2
	numLeafChildTablesPerMidLevelTable := 3

	// Two mid-level partitions, each sub-partitioned by category
	for r := range numMidLevelTables {
		mid := fmt.Sprintf(`%s."Region_%d"`, schemaNameDDL, r)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d) PARTITION BY RANGE (category)`,
			mid, rootTableDDL, r*50, (r+1)*50))
		require.NoError(t, err)

		// Three leaf partitions per mid-level
		for c := range numLeafChildTablesPerMidLevelTable {
			leaf := fmt.Sprintf(`%s."Region_%d_Cat_%d"`, schemaNameDDL, r, c)
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
				leaf, mid, c*33, (c+1)*33))
			require.NoError(t, err)
		}
	}

	// 6 leaf tables total, insert 20 rows into each
	// expectedLeaves uses unquoted names since that's what format('%s.%s', ...) in pg_class returns
	expectedLeaves := make([]string, 0, numLeafChildTablesPerMidLevelTable*numMidLevelTables)
	for r := range numMidLevelTables {
		for c := range numLeafChildTablesPerMidLevelTable {
			leaf := fmt.Sprintf("%s.Region_%d_Cat_%d", schemaName, r, c)
			expectedLeaves = append(expectedLeaves, leaf)
			for j := range rowsPerPartition {
				_, err = conn.Exec(t.Context(), fmt.Sprintf(
					`INSERT INTO %s (region, category, value) VALUES ($1, $2, $3)`, rootTableDDL),
					r*50, c*33+j%33, fmt.Sprintf("v_%d_%d_%d", r, c, j))
				require.NoError(t, err)
			}
		}
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testMultiLevel"))),
	}
	query := fmt.Sprintf(`SELECT * FROM %s WHERE ctid BETWEEN {{.start}} AND {{.end}}`, rootTableDDL)
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_multi_level",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 12,
		Query:                 query,
		WatermarkTable:        rootTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, partitions)

	childTableCounts := make(map[string]int)
	for _, p := range partitions {
		require.Nil(t, p.Range)
		require.NotEmpty(t, p.ChildTableRanges)
		for _, ctr := range p.ChildTableRanges {
			require.NotEmpty(t, ctr.Table)
			childTableCounts[ctr.Table]++
		}
	}

	require.Len(t, childTableCounts, numLeafChildTablesPerMidLevelTable*numMidLevelTables)
	for _, leaf := range expectedLeaves {
		require.Positive(t, childTableCounts[leaf])
	}
	for r := range numMidLevelTables {
		mid := fmt.Sprintf("%s.Region_%d", schemaName, r)
		require.Zero(t, childTableCounts[mid], mid)
	}
}

func TestCTIDPartitioningOnEmptyPartitionedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, connStr := setupTestSchema(t)

	parentTable := schemaName + ".empty_partitioned"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			partition_key INT NOT NULL,
			value TEXT,
			PRIMARY KEY (partition_key, id)
		) PARTITION BY RANGE (partition_key)
	`, parentTable))
	require.NoError(t, err)

	for i := range 4 {
		child := fmt.Sprintf("%s.empty_child_%d", schemaName, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
			child, parentTable, i*25, (i+1)*25))
		require.NoError(t, err)
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testEmptyPartitioned"))),
	}
	query := fmt.Sprintf(`SELECT * FROM %s WHERE ctid BETWEEN {{.start}} AND {{.end}}`, parentTable)
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_empty_partitioned",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 4,
		Query:                 query,
		WatermarkTable:        parentTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.Empty(t, partitions)
}

func TestCTIDPartitioningGroupingWhenChildrenExceedBudget(t *testing.T) {
	t.Parallel()
	schemaName, conn, connStr := setupTestSchema(t)

	parentTable := schemaName + ".many_children"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			partition_key INT NOT NULL,
			value TEXT,
			PRIMARY KEY (partition_key, id)
		) PARTITION BY RANGE (partition_key)
	`, parentTable))
	require.NoError(t, err)

	numRowsPerChildTable := 10
	numChildTables := 20
	numPartitionsBudget := uint32(8)
	allChildren := make([]string, numChildTables)
	for i := range numChildTables {
		allChildren[i] = fmt.Sprintf("%s.many_child_%d", schemaName, i)
		lo := i * 5
		hi := (i + 1) * 5
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
			allChildren[i], parentTable, lo, hi))
		require.NoError(t, err)
	}

	for i := range numChildTables {
		for j := range numRowsPerChildTable {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (partition_key, value) VALUES ($1, $2)`, parentTable),
				i*5+(j%5), fmt.Sprintf("val_%d_%d", i, j))
			require.NoError(t, err)
		}
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testGrouping"))),
	}
	query := fmt.Sprintf(`SELECT * FROM %s WHERE ctid BETWEEN {{.start}} AND {{.end}}`, parentTable)
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_grouping",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: numPartitionsBudget,
		Query:                 query,
		WatermarkTable:        parentTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, partitions)
	require.LessOrEqual(t, len(partitions), int(numPartitionsBudget))

	childTablesCovered := make(map[string]bool)
	for _, p := range partitions {
		require.NotEmpty(t, p.ChildTableRanges)
		for _, ctr := range p.ChildTableRanges {
			require.NotEmpty(t, ctr.Table)
			childTablesCovered[ctr.Table] = true
		}
	}
	require.Len(t, childTablesCovered, numChildTables)
	for _, child := range allChildren {
		require.True(t, childTablesCovered[child])
	}
}

func TestCTIDPartitioningOnInheritedTable(t *testing.T) {
	t.Parallel()
	_, conn, connStr := setupTestSchema(t)

	// Use a mixed-case schema name as well to verify OID-based lookups work
	// for both schema and table identifiers (to_regclass lowercases unquoted identifiers).
	schemaName := "Test_" + common.RandomString(8)
	schemaNameDDL := `"` + schemaName + `"`
	_, err := conn.Exec(t.Context(), `CREATE SCHEMA `+schemaNameDDL)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(t.Context(), `DROP SCHEMA `+schemaNameDDL+` CASCADE`); err != nil {
			t.Logf("Failed to drop schema: %v", err)
		}
	})

	// Mixed-case names to verify OID-based lookups work (to_regclass lowercases unquoted identifiers).
	// parentTable is the unquoted form passed to PeerDB; parentTableDDL is the quoted form for SQL DDL.
	parentTable := schemaName + ".ParentInh"
	parentTableDDL := schemaNameDDL + `."ParentInh"`
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, value TEXT)`, parentTableDDL))
	require.NoError(t, err)

	numChildren := 3
	rowsPerTable := 20
	childTablesDDL := make([]string, numChildren)
	for i := range numChildren {
		childTablesDDL[i] = fmt.Sprintf(`%s."ChildInh_%d"`, schemaNameDDL, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, childTablesDDL[i], parentTableDDL))
		require.NoError(t, err)
	}

	for j := range rowsPerTable {
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`INSERT INTO %s (value) VALUES ($1)`, parentTableDDL), fmt.Sprintf("parent_%d", j))
		require.NoError(t, err)
	}
	for i, child := range childTablesDDL {
		for j := range rowsPerTable {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (value) VALUES ($1)`, child), fmt.Sprintf("child_%d_%d", i, j))
			require.NoError(t, err)
		}
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testInherited"))),
	}
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_inherited",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 8,
		WatermarkTable:        parentTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, partitions)

	childTablesCovered := make(map[string]bool)
	for _, p := range partitions {
		require.NotEmpty(t, p.ChildTableRanges)
		for _, ctr := range p.ChildTableRanges {
			childTablesCovered[ctr.Table] = true
		}
	}
	// pg_class returns unquoted names from format('%s.%s', ...) so assertions use the unquoted form
	require.Len(t, childTablesCovered, 1+numChildren)
	require.True(t, childTablesCovered[schemaName+".ParentInh"])
	for i := range numChildren {
		require.True(t, childTablesCovered[fmt.Sprintf("%s.ChildInh_%d", schemaName, i)])
	}
}

func TestCTIDPartitioningOnMultiLevelInheritedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, connStr := setupTestSchema(t)

	grandparent := schemaName + ".grandparent"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, value TEXT)`, grandparent))
	require.NoError(t, err)

	parent1 := schemaName + ".parent_1"
	parent2 := schemaName + ".parent_2"
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, parent1, grandparent))
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, parent2, grandparent))
	require.NoError(t, err)

	leaf1 := schemaName + ".leaf_1"
	leaf2 := schemaName + ".leaf_2"
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, leaf1, parent1))
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, leaf2, parent2))
	require.NoError(t, err)

	rowsPerTable := 15
	allTables := []string{grandparent, parent1, parent2, leaf1, leaf2}
	for _, tbl := range allTables {
		for j := range rowsPerTable {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (value) VALUES ($1)`, tbl), fmt.Sprintf("v_%d", j))
			require.NoError(t, err)
		}
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testMultiLevelInherited"))),
	}
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_multi_inherited",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 10,
		WatermarkTable:        grandparent,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, partitions)

	tablesCovered := make(map[string]bool)
	for _, p := range partitions {
		require.NotEmpty(t, p.ChildTableRanges)
		for _, ctr := range p.ChildTableRanges {
			tablesCovered[ctr.Table] = true
		}
	}
	require.Len(t, tablesCovered, len(allTables))
	for _, tbl := range allTables {
		require.True(t, tablesCovered[tbl])
	}
}

func TestCTIDPartitioningOnEmptyInheritedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, connStr := setupTestSchema(t)

	parentTable := schemaName + ".empty_inh"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY,value TEXT)`, parentTable))
	require.NoError(t, err)

	for i := range 3 {
		child := fmt.Sprintf("%s.empty_inh_child_%d", schemaName, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s () INHERITS (%s)`, child, parentTable))
		require.NoError(t, err)
	}

	c := &PostgresConnector{
		connStr: connStr,
		Config:  &protos.PostgresConfig{},
		conn:    conn,
		logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testAllEmptyInherited"))),
	}
	partitions, err := c.GetQRepPartitions(t.Context(), &protos.QRepConfig{
		FlowJobName:           "test_ctid_all_empty_inherited",
		NumRowsPerPartition:   10,
		NumPartitionsOverride: 4,
		WatermarkTable:        parentTable,
		WatermarkColumn:       "ctid",
	}, nil)
	require.NoError(t, err)
	require.Empty(t, partitions)
}

// A child dropped after the snapshot was exported is still listed by the snapshot's
// pg_inherits, but pg_relation_size of it is NULL; it must be skipped, not fail the scan.
func TestCTIDPartitioningSkipsChildDroppedAfterSnapshot(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		createChild string
	}{
		{name: "partitioned", createChild: `CREATE TABLE %[1]s PARTITION OF %[2]s FOR VALUES FROM (%[3]d) TO (%[3]d + 100)`},
		{name: "inherited", createChild: `CREATE TABLE %[1]s () INHERITS (%[2]s)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			schemaName, conn, connStr := setupTestSchema(t)

			parentTable := schemaName + ".parent"
			createParent := `CREATE TABLE %s (id SERIAL, partition_key INT NOT NULL, value TEXT)`
			if tc.name == "partitioned" {
				createParent += ` PARTITION BY RANGE (partition_key)`
			}
			_, err := conn.Exec(ctx, fmt.Sprintf(createParent, parentTable))
			require.NoError(t, err)

			childTables := make([]string, 3)
			for i := range childTables {
				childTables[i] = fmt.Sprintf("%s.child_%d", schemaName, i)
				_, err = conn.Exec(ctx, fmt.Sprintf(tc.createChild, childTables[i], parentTable, i*100))
				require.NoError(t, err)
				_, err = conn.Exec(ctx, fmt.Sprintf(
					`INSERT INTO %s (partition_key, value) SELECT %d + g, 'v' FROM generate_series(0, 49) g`,
					childTables[i], i*100))
				require.NoError(t, err)
			}

			exporter, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
			require.NoError(t, err)
			t.Cleanup(func() { exporter.Close() })
			exportTx, err := exporter.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			t.Cleanup(func() { _ = exportTx.Rollback(context.Background()) })
			var snapshot string
			require.NoError(t, exportTx.QueryRow(ctx, "SELECT pg_export_snapshot()").Scan(&snapshot))

			_, err = conn.Exec(ctx, "DROP TABLE "+childTables[1])
			require.NoError(t, err)

			c := &PostgresConnector{
				connStr: connStr,
				Config:  &protos.PostgresConfig{},
				conn:    conn,
				logger:  log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testDroppedChild"))),
			}
			// NumPartitionsOverride exercises CTIDBlockPartitioningFunc directly; without it,
			// ComputeNumPartitions sums per-child estimates first.
			for _, numPartitionsOverride := range []uint32{4, 0} {
				partitions, err := c.GetQRepPartitions(ctx, &protos.QRepConfig{
					FlowJobName:           "test_ctid_dropped_child",
					NumRowsPerPartition:   10,
					NumPartitionsOverride: numPartitionsOverride,
					WatermarkTable:        parentTable,
					WatermarkColumn:       "ctid",
					SnapshotName:          snapshot,
				}, nil)
				require.NoError(t, err)

				covered := make(map[string]bool)
				for _, p := range partitions {
					for _, ctr := range p.ChildTableRanges {
						covered[ctr.Table] = true
					}
				}
				require.Equal(t, map[string]bool{childTables[0]: true, childTables[2]: true}, covered,
					"numPartitionsOverride=%d", numPartitionsOverride)
			}
		})
	}
}

// analyzeTables runs ANALYZE on each table so that pg_class.reltuples/relpages are
// populated; without this the density-based row estimate is 0 and ComputeNumPartitions
// falls back to a precise COUNT(*) instead of exercising the estimation path.
func analyzeTables(t *testing.T, conn *pgx.Conn, tables []string) {
	t.Helper()
	for _, tbl := range tables {
		if _, err := conn.Exec(t.Context(), "ANALYZE "+tbl); err != nil {
			t.Fatalf("Failed to ANALYZE %s: %v", tbl, err)
		}
	}
}

// computeNumPartitionsForTest runs ComputeNumPartitions against watermarkTable inside a
// read-only transaction. It canonicalizes the identifier exactly like GetQRepPartitions so
// mixed-case names resolve through the OID-based lookups.
func computeNumPartitionsForTest(t *testing.T, conn *pgx.Conn, watermarkTable string, rowsPerPartition int64) int64 {
	t.Helper()
	parsed, err := common.ParseTableIdentifier(watermarkTable)
	require.NoError(t, err)

	tx, err := conn.BeginTx(t.Context(), pgx.TxOptions{AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer tx.Rollback(t.Context()) //nolint:errcheck

	pp := PartitionParams{
		tx:             tx,
		watermarkTable: parsed.String(),
		logger:         log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testComputeNumPartitions"))),
	}
	numPartitions, err := ComputeNumPartitions(t.Context(), pp, rowsPerPartition)
	require.NoError(t, err)
	return numPartitions
}

// sumEstimatedRows walks watermarkTable's partition/inheritance tree and returns the estimated
// row count summed across the discovered tables (the same value ComputeNumPartitions uses),
// along with the discovered table names. This directly exercises the density-based estimation,
// distinguishing it from the precise COUNT(*) fallback.
func sumEstimatedRows(t *testing.T, conn *pgx.Conn, watermarkTable string) (int64, []string) {
	t.Helper()
	parsed, err := common.ParseTableIdentifier(watermarkTable)
	require.NoError(t, err)

	tx, err := conn.BeginTx(t.Context(), pgx.TxOptions{AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer tx.Rollback(t.Context()) //nolint:errcheck

	tc, err := classifyTable(t.Context(), tx, parsed.String())
	require.NoError(t, err)

	var stats map[string]tableBlockStats
	switch {
	case tc.relkind == "p":
		stats, err = getPartitionedTables(t.Context(), tx, tc.oid)
	case tc.relhassubclass:
		stats, err = getInheritedTables(t.Context(), tx, tc.oid, tc.qualifiedName, make(map[uint32]struct{}))
	default:
		t.Fatalf("table %s is neither partitioned nor inherited", watermarkTable)
	}
	require.NoError(t, err)

	var estimated int64
	tables := make([]string, 0, len(stats))
	for name, bs := range stats {
		estimated += int64(bs.blockDensity * float64(bs.blockCount))
		tables = append(tables, name)
	}
	return estimated, tables
}

// TestComputeNumPartitionsOnPartitionedTable mirrors TestCTIDPartitioningOnPartitionedTable:
// a single-level range-partitioned table. ComputeNumPartitions should sum the estimated row
// counts of the leaf partitions (the partitioned parent itself stores no rows).
func TestComputeNumPartitionsOnPartitionedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, _ := setupTestSchema(t)

	parentTable := schemaName + ".partitioned_test"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			partition_key INT NOT NULL,
			value TEXT,
			PRIMARY KEY (partition_key, id)
		) PARTITION BY RANGE (partition_key)
	`, parentTable))
	require.NoError(t, err)

	rowsPerChild := 25
	numChildTables := 4
	totalRows := int64(rowsPerChild * numChildTables) // 100
	tablesToAnalyze := []string{parentTable}
	for i := range numChildTables {
		child := fmt.Sprintf("%s.child_%d", schemaName, i)
		lo := i * rowsPerChild
		hi := (i + 1) * rowsPerChild
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
			child, parentTable, lo, hi))
		require.NoError(t, err)
		tablesToAnalyze = append(tablesToAnalyze, child)
	}
	for i := range numChildTables {
		for j := range rowsPerChild {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (partition_key, value) VALUES ($1, $2)`, parentTable),
				i*rowsPerChild+j, fmt.Sprintf("val_%d_%d", i, j))
			require.NoError(t, err)
		}
	}
	analyzeTables(t, conn, tablesToAnalyze)

	// The estimate should sum the leaf partitions only and be close to the actual row count.
	estimated, tables := sumEstimatedRows(t, conn, parentTable)
	require.Len(t, tables, numChildTables)
	require.InDelta(t, totalRows, estimated, float64(totalRows)*0.1,
		"estimated rows %d should be within 10%% of actual %d", estimated, totalRows)

	// 100 estimated rows / 40 per partition = DivCeil(100, 40) = 3
	rowsPerPartition := int64(40)
	numPartitions := computeNumPartitionsForTest(t, conn, parentTable, rowsPerPartition)
	require.Equal(t, shared.DivCeil(totalRows, rowsPerPartition), numPartitions)
}

// TestComputeNumPartitionsOnMultiLevelPartitionedTable mirrors
// TestCTIDPartitioningOnMultiLevelPartitionedTable: a multi-level partitioned table with
// mixed-case schema/table names (to verify OID-based lookups). ComputeNumPartitions should
// recurse to the leaf partitions and sum their estimated row counts.
func TestComputeNumPartitionsOnMultiLevelPartitionedTable(t *testing.T) {
	t.Parallel()
	_, conn, _ := setupTestSchema(t)

	// Mixed-case schema/table names to verify OID-based lookups (to_regclass lowercases
	// unquoted identifiers).
	schemaName := "Test_" + common.RandomString(8)
	schemaNameDDL := `"` + schemaName + `"`
	_, err := conn.Exec(t.Context(), `CREATE SCHEMA `+schemaNameDDL)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(t.Context(), `DROP SCHEMA `+schemaNameDDL+` CASCADE`); err != nil {
			t.Logf("Failed to drop schema: %v", err)
		}
	})

	rootTable := schemaName + ".MultiLevel"
	rootTableDDL := schemaNameDDL + `."MultiLevel"`
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			region INT NOT NULL,
			category INT NOT NULL,
			value TEXT,
			PRIMARY KEY (region, category, id)
		) PARTITION BY RANGE (region)
	`, rootTableDDL))
	require.NoError(t, err)

	rowsPerLeaf := 20
	numMidLevelTables := 2
	numLeafPerMid := 3
	totalRows := int64(rowsPerLeaf * numMidLevelTables * numLeafPerMid) // 120
	tablesToAnalyze := []string{rootTableDDL}
	for r := range numMidLevelTables {
		mid := fmt.Sprintf(`%s."Region_%d"`, schemaNameDDL, r)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d) PARTITION BY RANGE (category)`,
			mid, rootTableDDL, r*50, (r+1)*50))
		require.NoError(t, err)
		tablesToAnalyze = append(tablesToAnalyze, mid)

		for c := range numLeafPerMid {
			leaf := fmt.Sprintf(`%s."Region_%d_Cat_%d"`, schemaNameDDL, r, c)
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
				leaf, mid, c*33, (c+1)*33))
			require.NoError(t, err)
			tablesToAnalyze = append(tablesToAnalyze, leaf)
		}
	}
	for r := range numMidLevelTables {
		for c := range numLeafPerMid {
			for j := range rowsPerLeaf {
				_, err = conn.Exec(t.Context(), fmt.Sprintf(
					`INSERT INTO %s (region, category, value) VALUES ($1, $2, $3)`, rootTableDDL),
					r*50, c*33+j%33, fmt.Sprintf("v_%d_%d_%d", r, c, j))
				require.NoError(t, err)
			}
		}
	}
	analyzeTables(t, conn, tablesToAnalyze)

	// Only the 6 leaf partitions store rows; mid-level partitioned tables are recursed through.
	estimated, tables := sumEstimatedRows(t, conn, rootTable)
	require.Len(t, tables, numMidLevelTables*numLeafPerMid)
	require.InDelta(t, totalRows, estimated, float64(totalRows)*0.1,
		"estimated rows %d should be within 10%% of actual %d", estimated, totalRows)

	// 120 estimated rows / 50 per partition = DivCeil(120, 50) = 3
	rowsPerPartition := int64(50)
	numPartitions := computeNumPartitionsForTest(t, conn, rootTable, rowsPerPartition)
	require.Equal(t, shared.DivCeil(totalRows, rowsPerPartition), numPartitions)
}

// TestComputeNumPartitionsOnEmptyPartitionedTable mirrors
// TestCTIDPartitioningOnEmptyPartitionedTable: a partitioned table with only empty partitions.
// The estimate is 0 (which also exercises the relpages=0 guard), so ComputeNumPartitions falls
// back to COUNT(*) and returns no partitions.
func TestComputeNumPartitionsOnEmptyPartitionedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, _ := setupTestSchema(t)

	parentTable := schemaName + ".empty_partitioned"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL,
			partition_key INT NOT NULL,
			value TEXT,
			PRIMARY KEY (partition_key, id)
		) PARTITION BY RANGE (partition_key)
	`, parentTable))
	require.NoError(t, err)

	tablesToAnalyze := []string{parentTable}
	for i := range 4 {
		child := fmt.Sprintf("%s.empty_child_%d", schemaName, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)`,
			child, parentTable, i*25, (i+1)*25))
		require.NoError(t, err)
		tablesToAnalyze = append(tablesToAnalyze, child)
	}
	analyzeTables(t, conn, tablesToAnalyze)

	numPartitions := computeNumPartitionsForTest(t, conn, parentTable, 10)
	require.Zero(t, numPartitions)
}

// TestComputeNumPartitionsOnInheritedTable mirrors TestCTIDPartitioningOnInheritedTable:
// a single-level inheritance hierarchy with mixed-case names. ComputeNumPartitions should sum
// the estimated row counts across the parent (which stores its own rows) and every child.
func TestComputeNumPartitionsOnInheritedTable(t *testing.T) {
	t.Parallel()
	_, conn, _ := setupTestSchema(t)

	// Mixed-case schema/table names to verify OID-based lookups.
	schemaName := "Test_" + common.RandomString(8)
	schemaNameDDL := `"` + schemaName + `"`
	_, err := conn.Exec(t.Context(), `CREATE SCHEMA `+schemaNameDDL)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := conn.Exec(t.Context(), `DROP SCHEMA `+schemaNameDDL+` CASCADE`); err != nil {
			t.Logf("Failed to drop schema: %v", err)
		}
	})

	parentTable := schemaName + ".ParentInh"
	parentTableDDL := schemaNameDDL + `."ParentInh"`
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, value TEXT)`, parentTableDDL))
	require.NoError(t, err)

	numChildren := 3
	rowsPerTable := 20
	// The parent stores its own rows in the inheritance case, so it counts toward the total.
	totalRows := int64(rowsPerTable * (numChildren + 1)) // 80
	tablesToAnalyze := []string{parentTableDDL}
	childTablesDDL := make([]string, numChildren)
	for i := range numChildren {
		childTablesDDL[i] = fmt.Sprintf(`%s."ChildInh_%d"`, schemaNameDDL, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, childTablesDDL[i], parentTableDDL))
		require.NoError(t, err)
		tablesToAnalyze = append(tablesToAnalyze, childTablesDDL[i])
	}
	for j := range rowsPerTable {
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`INSERT INTO %s (value) VALUES ($1)`, parentTableDDL), fmt.Sprintf("parent_%d", j))
		require.NoError(t, err)
	}
	for i, child := range childTablesDDL {
		for j := range rowsPerTable {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (value) VALUES ($1)`, child), fmt.Sprintf("child_%d_%d", i, j))
			require.NoError(t, err)
		}
	}
	analyzeTables(t, conn, tablesToAnalyze)

	// The estimate should cover the parent plus every child.
	estimated, tables := sumEstimatedRows(t, conn, parentTable)
	require.Len(t, tables, numChildren+1)
	require.InDelta(t, totalRows, estimated, float64(totalRows)*0.1,
		"estimated rows %d should be within 10%% of actual %d", estimated, totalRows)

	// 80 estimated rows / 30 per partition = DivCeil(80, 30) = 3
	rowsPerPartition := int64(30)
	numPartitions := computeNumPartitionsForTest(t, conn, parentTable, rowsPerPartition)
	require.Equal(t, shared.DivCeil(totalRows, rowsPerPartition), numPartitions)
}

// TestComputeNumPartitionsOnMultiLevelInheritedTable mirrors
// TestCTIDPartitioningOnMultiLevelInheritedTable: a grandparent -> parents -> leaves hierarchy
// where every table stores its own rows. ComputeNumPartitions should sum estimates across all
// of them.
func TestComputeNumPartitionsOnMultiLevelInheritedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, _ := setupTestSchema(t)

	grandparent := schemaName + ".grandparent"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, value TEXT)`, grandparent))
	require.NoError(t, err)

	parent1 := schemaName + ".parent_1"
	parent2 := schemaName + ".parent_2"
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, parent1, grandparent))
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, parent2, grandparent))
	require.NoError(t, err)

	leaf1 := schemaName + ".leaf_1"
	leaf2 := schemaName + ".leaf_2"
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, leaf1, parent1))
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s () INHERITS (%s)`, leaf2, parent2))
	require.NoError(t, err)

	rowsPerTable := 15
	allTables := []string{grandparent, parent1, parent2, leaf1, leaf2}
	totalRows := int64(rowsPerTable * len(allTables)) // 75
	for _, tbl := range allTables {
		for j := range rowsPerTable {
			_, err = conn.Exec(t.Context(), fmt.Sprintf(
				`INSERT INTO %s (value) VALUES ($1)`, tbl), fmt.Sprintf("v_%d", j))
			require.NoError(t, err)
		}
	}
	analyzeTables(t, conn, allTables)

	// The estimate should cover every table in the hierarchy.
	estimated, tables := sumEstimatedRows(t, conn, grandparent)
	require.Len(t, tables, len(allTables))
	require.InDelta(t, totalRows, estimated, float64(totalRows)*0.1,
		"estimated rows %d should be within 10%% of actual %d", estimated, totalRows)

	// 75 estimated rows / 30 per partition = DivCeil(75, 30) = 3
	rowsPerPartition := int64(30)
	numPartitions := computeNumPartitionsForTest(t, conn, grandparent, rowsPerPartition)
	require.Equal(t, shared.DivCeil(totalRows, rowsPerPartition), numPartitions)
}

// TestComputeNumPartitionsOnEmptyInheritedTable mirrors
// TestCTIDPartitioningOnEmptyInheritedTable: an inheritance hierarchy with no rows anywhere.
// The estimate is 0 (also exercising the relpages=0 guard), so ComputeNumPartitions falls back
// to COUNT(*) and returns no partitions.
func TestComputeNumPartitionsOnEmptyInheritedTable(t *testing.T) {
	t.Parallel()
	schemaName, conn, _ := setupTestSchema(t)

	parentTable := schemaName + ".empty_inh"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, value TEXT)`, parentTable))
	require.NoError(t, err)

	tablesToAnalyze := []string{parentTable}
	for i := range 3 {
		child := fmt.Sprintf("%s.empty_inh_child_%d", schemaName, i)
		_, err = conn.Exec(t.Context(), fmt.Sprintf(
			`CREATE TABLE %s () INHERITS (%s)`, child, parentTable))
		require.NoError(t, err)
		tablesToAnalyze = append(tablesToAnalyze, child)
	}
	analyzeTables(t, conn, tablesToAnalyze)

	numPartitions := computeNumPartitionsForTest(t, conn, parentTable, 10)
	require.Zero(t, numPartitions)
}

func TestEstimatedNumRowsForTableFractionHandling(t *testing.T) {
	t.Parallel()
	schemaName, conn, _ := setupTestSchema(t)

	table := schemaName + ".estimated_num_rows"
	_, err := conn.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s (id INT, pad TEXT)`, table))
	require.NoError(t, err)

	const numRows = 1009
	_, err = conn.Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO %s SELECT i, repeat('x', 100) FROM generate_series(1, %d) i`, table, numRows))
	require.NoError(t, err)

	// ANALYZE will scan the entire table when it's this small, returning 1009 reltuples.
	// Dividing 1009 by any pages count between 2 and 1008 produces a fraction.
	analyzeTables(t, conn, []string{table})

	tx, err := conn.BeginTx(t.Context(), pgx.TxOptions{AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer tx.Rollback(t.Context()) //nolint:errcheck

	pp := PartitionParams{
		tx:             tx,
		watermarkTable: table,
		logger:         log.NewStructuredLogger(slog.With(slog.String(string(shared.FlowNameKey), "testFractionalEstimate"))),
	}
	estimate, err := estimatedNumRowsForTable(t.Context(), pp)
	require.NoError(t, err)
	require.Positive(t, estimate)
}

// returns the number of rows inserted
func prepareTestData(t *testing.T, pool *pgx.Conn, schema string, includeNulls bool) int {
	t.Helper()

	// Define the start and end times
	startTime := time.Date(2010, time.January, 1, 10, 0, 0, 0, time.UTC)
	endTime := time.Date(2010, time.January, 31, 10, 0, 0, 0, time.UTC)

	rowsCount := 0
	for tm := startTime; tm.Before(endTime); tm = tm.Add(24 * time.Hour) {
		rowsCount += 1
		_, err := pool.Exec(t.Context(), fmt.Sprintf(`
			INSERT INTO %s.test (value, "from") VALUES ($1, $2)
		`, schema), rowsCount, tm)
		if err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}

	if includeNulls {
		// add some rows with null "from" value to ensure they get partitioned correctly as well
		for i := range 12 {
			rowsCount += 1
			_, err := pool.Exec(t.Context(), fmt.Sprintf(`
				INSERT INTO %s.test (value, "from") VALUES ($1, NULL)
			`, schema), rowsCount+i+1)
			if err != nil {
				t.Fatalf("Failed to insert test data with null from value: %v", err)
			}
		}
	}

	return rowsCount
}
