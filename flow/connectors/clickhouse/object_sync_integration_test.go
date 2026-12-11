//go:build tilt

package connclickhouse

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type staticHeaderProvider http.Header

func (p staticHeaderProvider) GetHeaders(context.Context) (http.Header, error) {
	return http.Header(p), nil
}

func TestFetchURLBatchLimits(t *testing.T) {
	ctx := t.Context()

	conn, err := NewClickHouseConnector(ctx, nil, &protos.ClickhouseConfig{
		Host:       testutil.ClickHouseTestHost(),
		Port:       testutil.ClickHouseTestPort(),
		Database:   "default",
		DisableTls: true,
	})
	require.NoError(t, err)
	defer conn.Close()

	// Baseline: whatever the server's effective defaults are.
	baseline, err := conn.fetchURLBatchLimits(ctx)
	require.NoError(t, err)
	require.Positive(t, baseline.maxURLBytes)
	require.Positive(t, baseline.maxURLCount)

	// Override the two settings for this query only. Values are deliberately distinct
	// from any plausible server default so the assertions can't pass by coincidence.
	const overrideMaxQuerySize int64 = 128 * 1024
	const overrideRemoteMaxAddresses int64 = 42
	overrideCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"max_query_size":                      overrideMaxQuerySize,
		"table_function_remote_max_addresses": overrideRemoteMaxAddresses,
	}))

	overridden, err := conn.fetchURLBatchLimits(overrideCtx)
	require.NoError(t, err)
	require.Equal(t, overrideMaxQuerySize*3/4, overridden.maxURLBytes)
	require.Equal(t, int(overrideRemoteMaxAddresses*9/10), overridden.maxURLCount)
	require.NotEqual(t, baseline, overridden, "override should change the computed limits")

	// The override was scoped to overrideCtx; a plain query still sees the baseline,
	// proving the setting did not leak into the shared connection (and other tests).
	after, err := conn.fetchURLBatchLimits(ctx)
	require.NoError(t, err)
	require.Equal(t, baseline, after)
}

func TestInsertFromURLBatchOutOfRangeDates(t *testing.T) {
	ctx := t.Context()

	conn, err := NewClickHouseConnector(ctx, nil, &protos.ClickhouseConfig{
		Host:       testutil.ClickHouseTestHost(),
		Port:       testutil.ClickHouseTestPort(),
		Database:   "default",
		DisableTls: true,
	})
	require.NoError(t, err)
	defer conn.Close()

	table := "test_url_out_of_range_dates_" + strings.ToLower(common.RandomString(8))
	require.NoError(t, conn.exec(ctx, "CREATE TABLE "+table+" (id Int64, d Date32, ad Array(Date32)) ENGINE = MergeTree ORDER BY id"))
	defer func() {
		require.NoError(t, conn.exec(context.Background(), "DROP TABLE IF EXISTS "+table))
	}()

	// The server serves its own Parquet over HTTP. Date32 arithmetic does not range-check, so this writes the
	// day numbers of BigQuery's 9999-12-31 and 0001-01-01 even where Date32 cannot hold them, as BigQuery export does.
	parquetURL := "http://localhost:8123/?query=" + url.QueryEscape(
		"SELECT 1::Int64 AS id, toDate32('1970-01-01') + 2932896 AS d, [toDate32('1970-01-01') - 719162] AS ad FORMAT Parquet")
	schema := types.QRecordSchema{Fields: []types.QField{
		{Name: "id", Type: types.QValueKindInt64},
		{Name: "d", Type: types.QValueKindDate},
		{Name: "ad", Type: types.QValueKindArrayDate},
	}}
	_, err = conn.insertFromURLBatch(ctx,
		&protos.QRepConfig{DestinationTableIdentifier: table, Version: shared.InternalVersion_Latest},
		[]string{parquetURL},
		staticHeaderProvider{},
		schema,
		conn.constructColumnNameFieldMap(schema.Fields),
		"Parquet",
	)
	require.NoError(t, err)

	// Before the extended Date32 range the reader saturates to 1900-01-01..2299-12-31; after it the values fit
	// as is. Either way they match what toDate32 yields on this server.
	var d, ad, expectedMax, expectedMin string
	require.NoError(t, conn.queryRow(ctx,
		"SELECT toString(d), toString(ad), toString(toDate32('9999-12-31')), toString([toDate32('0001-01-01')]) FROM "+table,
	).Scan(&d, &ad, &expectedMax, &expectedMin))
	require.Contains(t, []string{"2299-12-31", "9999-12-31"}, expectedMax)
	require.Equal(t, expectedMax, d)
	require.Equal(t, expectedMin, ad)
}
