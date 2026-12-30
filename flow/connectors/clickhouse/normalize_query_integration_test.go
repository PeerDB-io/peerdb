//go:build tilt

package connclickhouse

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestExtendedTimeToDateTime(t *testing.T) {
	ctx := context.Background()
	addr := fmt.Sprintf("%s:%d", testutil.ClickHouseTestHost(), testutil.ClickHouseTestPort())
	ch, err := clickhouse.Open(&clickhouse.Options{Addr: []string{addr}})
	if err != nil {
		t.Skipf("ClickHouse not available: %v", err)
	}
	if err := ch.Ping(ctx); err != nil {
		t.Skipf("ClickHouse not available: %v", err)
	}
	defer ch.Close()

	testCases := []struct {
		name     string
		duration time.Duration
	}{
		{"zero", 0},
		{"normal", 1*time.Hour + 2*time.Minute + 3*time.Second + 123456*time.Microsecond},
		{"extended_hours", 838*time.Hour + 59*time.Minute + 59*time.Second + 999999*time.Microsecond},
		{"negative", -1 * time.Minute},
		{"negative_extended", -123*time.Hour - 45*time.Minute - 7*time.Second - 899999*time.Microsecond},
		{"precision_test", 18*time.Hour + 18*time.Minute + 8*time.Second + 511787*time.Microsecond},
		{"trailing_zeros_test", 18*time.Hour + 18*time.Minute + 8*time.Second + 500000*time.Microsecond},
	}

	for _, time64Supported := range []bool{false, true} {
		for _, tc := range testCases {
			t.Run(fmt.Sprintf("%s/time64Supported=%v", tc.name, time64Supported), func(t *testing.T) {
				projectionExpr := extendedTimeToDateTime(
					fmt.Sprintf("'%s'", types.FormatExtendedTimeDuration(tc.duration)), time64Supported)

				var result time.Time
				require.NoError(t, ch.QueryRow(ctx, "SELECT "+projectionExpr).Scan(&result))
				expected := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).Add(tc.duration)
				require.Equal(t, expected.UnixMicro(), result.UnixMicro())
			})
		}
		t.Run(fmt.Sprintf("%s/time64Supported=%v", "null", time64Supported), func(t *testing.T) {
			var result *time.Time
			require.NoError(t, ch.QueryRow(ctx, "SELECT "+extendedTimeToDateTime("null", time64Supported)).Scan(&result))
			require.Nil(t, result)
		})
	}
}

// With primary key updates enabled, an update that carries no old row is stored with '{}' as match data.
// It must not delete the row whose key is the zero value.
func TestPrimaryUpdateWithoutOldRowKeepsZeroKey(t *testing.T) {
	ctx := t.Context()
	addr := fmt.Sprintf("%s:%d", testutil.ClickHouseTestHost(), testutil.ClickHouseTestPort())
	ch, err := clickhouse.Open(&clickhouse.Options{Addr: []string{addr}})
	require.NoError(t, err)
	defer ch.Close()

	suffix := common.RandomString(8)
	rawTable, dstTable := "raw_zero_key_"+suffix, "dst_zero_key_"+suffix
	require.NoError(t, ch.Exec(ctx, fmt.Sprintf("CREATE TABLE %s %s ENGINE = MergeTree ORDER BY _peerdb_batch_id", rawTable, rawColumns)))
	defer func() { require.NoError(t, ch.Exec(context.Background(), "DROP TABLE "+rawTable)) }()
	require.NoError(t, ch.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (id Int64, name String, _peerdb_is_deleted UInt8, _peerdb_version Int64)"+
			" ENGINE = ReplacingMergeTree(_peerdb_version) ORDER BY id", dstTable)))
	defer func() { require.NoError(t, ch.Exec(context.Background(), "DROP TABLE "+dstTable)) }()

	require.NoError(t, ch.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (_peerdb_timestamp, _peerdb_destination_table_name,
		_peerdb_data, _peerdb_record_type, _peerdb_match_data, _peerdb_batch_id) VALUES
		(10, '%[2]s', '{"id":0,"name":"zero"}', 0, '', 1),
		(20, '%[2]s', '{"id":5,"name":"five"}', 0, '', 1),
		(30, '%[2]s', '{"id":6,"name":"six"}', 0, '', 1),
		(40, '%[2]s', '{"id":5,"name":"changed"}', 1, '{}', 1),
		(50, '%[2]s', '{"id":7,"name":"six"}', 1, '{"id":6,"name":null}', 1)`, rawTable, dstTable)))

	query, err := NewNormalizeQueryGenerator(
		dstTable,
		map[string]*protos.TableSchema{dstTable: {Columns: []*protos.FieldDescription{
			{Name: "id", Type: string(types.QValueKindInt64), TypeModifier: -1},
			{Name: "name", Type: string(types.QValueKindString), TypeModifier: -1},
		}}},
		[]*protos.TableMapping{{SourceTableIdentifier: "src", DestinationTableIdentifier: dstTable}},
		1, 0,
		true, false,
		nil, rawTable, nil, false, "", 0, nil, protos.DBType_POSTGRES,
	).BuildQuery(ctx)
	require.NoError(t, err)
	require.NoError(t, ch.Exec(ctx, query))

	var live []string
	require.NoError(t, ch.QueryRow(ctx, fmt.Sprintf(
		"SELECT arraySort(groupArray(toString(id) || ':' || name)) FROM %s FINAL WHERE _peerdb_is_deleted = 0", dstTable)).Scan(&live))
	require.Equal(t, []string{"0:zero", "5:changed", "7:six"}, live)
}
