//go:build tilt

package connpostgres

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/shared"
)

func TestExecuteQueryWithTxReturnsProbeError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, schemaName := setupDB(t, "probe_error")
	defer connector.Close()
	defer teardownDB(t, connector.conn, schemaName)

	table := common.QuoteIdentifier(schemaName) + ".t"
	_, err := connector.conn.Exec(ctx, "CREATE TABLE "+table+"(id int PRIMARY KEY)")
	require.NoError(t, err)

	qe, err := connector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "test flow", "test part")
	require.NoError(t, err)

	_, writer := NewPgCopyPipe()
	_, _, err = qe.ExecuteQueryIntoSink(ctx, writer, "SELECT id FROM "+table+" WHERE id = 1 / 0")
	require.ErrorContains(t, err, "division by zero")
}

func TestExecuteQueryWithTxSnapshotColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, schemaName := setupDB(t, "snapshot_columns")
	defer connector.Close()
	defer teardownDB(t, connector.conn, schemaName)

	table := common.QuoteIdentifier(schemaName) + ".t"
	for _, stmt := range []string{
		"CREATE TABLE " + table + "(id int PRIMARY KEY, v text)",
		"INSERT INTO " + table + " VALUES (1, 'a'), (2, 'b')",
	} {
		_, err := connector.conn.Exec(ctx, stmt)
		require.NoError(t, err)
	}

	exporter, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
	require.NoError(t, err)
	defer exporter.Close()
	tx, err := exporter.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(ctx)) }()
	var snapshot string
	require.NoError(t, tx.QueryRow(ctx, "SELECT pg_export_snapshot()").Scan(&snapshot))

	for _, stmt := range []string{
		"ALTER TABLE " + table + " ADD COLUMN extra int",
		"ALTER TABLE " + table + " RENAME COLUMN v TO w",
		"INSERT INTO " + table + " VALUES (3, 'c', 3)",
	} {
		_, err := connector.conn.Exec(ctx, stmt)
		require.NoError(t, err)
	}

	qe, err := connector.NewQRepQueryExecutorSnapshot(
		ctx, nil, shared.InternalVersion_Latest, snapshot, "test flow", "test part", nil, nil)
	require.NoError(t, err)

	reader, writer := NewPgCopyPipe()
	var data []byte
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		data, _ = io.ReadAll(reader)
	}()
	_, _, err = qe.ExecuteQueryIntoSink(ctx, writer, "SELECT * FROM "+table)
	writer.Close(err)
	<-drained
	require.NoError(t, err)

	cols, err := reader.GetColumnNames()
	require.NoError(t, err)
	require.Equal(t, []string{"id", "v"}, cols)
	require.Equal(t, "1\ta\n2\tb\n", string(data))
}

// readChunks drains the pipe with a buffer the size of one CopyFrom read, recording each read's size.
func readChunks(reader PgCopyReader) ([]byte, []int, error) {
	var data []byte
	var sizes []int
	buf := make([]byte, 65536-5)
	for {
		n, err := reader.Read(buf)
		if n > 0 {
			data = append(data, buf[:n]...)
			sizes = append(sizes, n)
		}
		if errors.Is(err, io.EOF) {
			return data, sizes, nil
		} else if err != nil {
			return data, sizes, err
		}
	}
}

func TestExecuteQueryWithTxBuffersCopyData(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, schemaName := setupDB(t, "copy_buffer")
	defer connector.Close()
	defer teardownDB(t, connector.conn, schemaName)

	for _, tc := range []struct {
		name string
		rows int
	}{
		{name: "smaller_than_buffer", rows: 10},
		{name: "larger_than_buffer", rows: 50000},
	} {
		qe, err := connector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "test flow", "test part")
		require.NoError(t, err)

		reader, writer := NewPgCopyPipe()
		var data []byte
		var sizes []int
		var readErr error
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			data, sizes, readErr = readChunks(reader)
		}()
		rows, _, err := qe.ExecuteQueryIntoSink(ctx, writer,
			fmt.Sprintf("SELECT g, repeat('x', 100) FROM generate_series(1, %d) g", tc.rows))
		writer.Close(err)
		<-drained
		require.NoError(t, err, tc.name)
		require.NoError(t, readErr, tc.name)
		require.Equal(t, int64(tc.rows), rows, tc.name)

		var expected strings.Builder
		for i := 1; i <= tc.rows; i++ {
			expected.WriteString(strconv.Itoa(i) + "\t" + strings.Repeat("x", 100) + "\n")
		}
		require.Equal(t, expected.String(), string(data), tc.name)

		full, rest := expected.Len()/pgCopyBufferSize, expected.Len()%pgCopyBufferSize
		expectedSizes := make([]int, 0, full+1)
		for range full {
			expectedSizes = append(expectedSizes, pgCopyBufferSize)
		}
		if rest > 0 {
			expectedSizes = append(expectedSizes, rest)
		}
		require.Equal(t, expectedSizes, sizes, tc.name)
	}
}

func TestExecuteQueryWithTxCopyErrorMidStream(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector, schemaName := setupDB(t, "copy_error_mid_stream")
	defer connector.Close()
	defer teardownDB(t, connector.conn, schemaName)

	qe, err := connector.NewQRepQueryExecutor(ctx, nil, shared.InternalVersion_Latest, "test flow", "test part")
	require.NoError(t, err)

	const failAt = 50000
	reader, writer := NewPgCopyPipe()
	var data []byte
	var readErr error
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		data, _, readErr = readChunks(reader)
	}()
	_, _, err = qe.ExecuteQueryIntoSink(ctx, writer, fmt.Sprintf(
		"SELECT CASE WHEN g = %d THEN 1 / (g - g) ELSE g END FROM generate_series(1, %d) g", failAt, 2*failAt))
	writer.Close(err)
	<-drained
	require.ErrorContains(t, err, "division by zero")
	require.ErrorIs(t, readErr, err)

	// rows before the failure arrive only in whole chunks; the unflushed remainder never reaches the reader
	sentBeforeError := 0
	for i := 1; i < failAt; i++ {
		sentBeforeError += len(strconv.Itoa(i)) + 1
	}
	require.Len(t, data, sentBeforeError/pgCopyBufferSize*pgCopyBufferSize)
	_, err = reader.GetColumnNames()
	require.ErrorContains(t, err, "division by zero")
}
