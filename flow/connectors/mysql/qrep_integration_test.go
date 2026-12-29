//go:build tilt

package connmysql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/concurrency"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

// A watermark table that information_schema.columns no longer lists (dropped, or not readable by the user)
// must surface as a missing source table rather than an unclassified "no columns selected" error.
func TestPullQRepRecordsMissingWatermarkTable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	dbName := testDBName("qrep_missing")
	createTestDB(t, ctx, connector, dbName)

	_, _, err := connector.PullQRepRecords(ctx, shared.CatalogPool{}, nil, &protos.QRepConfig{
		FlowJobName:    "test_qrep_missing_watermark_table",
		WatermarkTable: dbName + ".missing",
	}, protos.DBType_CLICKHOUSE, &protos.QRepPartition{FullTablePartition: true}, model.NewQRecordStream(1))
	require.ErrorIs(t, err, shared.ErrTableDoesNotExist)
}

// The server rounds FLOAT to 6 significant digits in the text protocol that snapshots use, but not in the binlog.
func TestSnapshotFloatMatchesCDC(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	connector := newTestConnector(t, ctx)

	dbName := testDBName("Float_Snapshot")
	createTestDB(t, ctx, connector, dbName)
	table := dbName + ".Readings"
	quotedTable := "`" + dbName + "`.`Readings`"
	_, err := connector.Execute(ctx, "CREATE TABLE "+quotedTable+" (id INT PRIMARY KEY, `Val` FLOAT, `Required` FLOAT NOT NULL)")
	require.NoError(t, err)
	schemas, err := connector.GetTableSchema(ctx, nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: table}})
	require.NoError(t, err)

	req, otelManager := setupCDCPullRecords(ctx, t, connector, "test_snapshot_float_cdc")
	req.IdleTimeout = 5 * time.Second
	req.TableNameMapping = map[string]model.SourceTableMapping{table: {Name: table}}
	req.TableNameSchemaMapping = map[string]*protos.TableSchema{table: schemas[table]}
	req.InternalVersion = shared.InternalVersion_Latest

	for _, stmt := range []string{
		"INSERT INTO " + quotedTable + " VALUES (1, 16777215, 1234567), (2, -123456.79, 3.1415927)," +
			" (3, 3.4028235e38, 1.1754944e-38), (4, NULL, 0.1), (5, 1, 1)",
		"UPDATE " + quotedTable + " SET `Val` = 7654321, `Required` = 0.12345679 WHERE id = 5",
	} {
		_, err := connector.Execute(ctx, stmt)
		require.NoError(t, err)
	}
	exact := map[int32][2]any{
		1: {float32(16777215), float32(1234567)},
		2: {float32(-123456.79), float32(3.1415927)},
		3: {float32(3.4028235e38), float32(1.1754944e-38)},
		4: {nil, float32(0.1)},
		5: {float32(7654321), float32(0.12345679)},
	}

	pullSnapshot := func(t *testing.T, version uint32) map[int32][2]any {
		t.Helper()
		stream := model.NewQRecordStream(100)
		_, _, err := connector.PullQRepRecords(ctx, shared.CatalogPool{}, otelManager, &protos.QRepConfig{
			FlowJobName:    "test_snapshot_float",
			WatermarkTable: table,
			Version:        version,
		}, protos.DBType_CLICKHOUSE, &protos.QRepPartition{FullTablePartition: true}, stream)
		stream.Close(err)
		require.NoError(t, err)

		schema, err := stream.Schema()
		require.NoError(t, err)
		require.Equal(t, []types.QField{
			{Name: "id", Type: types.QValueKindInt32},
			{Name: "Val", Type: types.QValueKindFloat32, Nullable: true},
			{Name: "Required", Type: types.QValueKindFloat32},
		}, schema.Fields)

		rows := make(map[int32][2]any)
		for record := range stream.Records {
			rows[record[0].Value().(int32)] = [2]any{record[1].Value(), record[2].Value()}
		}
		return rows
	}

	t.Run("snapshot", func(t *testing.T) {
		require.Equal(t, exact, pullSnapshot(t, shared.InternalVersion_MySQLSnapshotExactFloat))
	})

	t.Run("snapshot of a mirror created before the change keeps rounded values", func(t *testing.T) {
		require.Equal(t, map[int32][2]any{
			1: {float32(16777200), float32(1234570)},
			2: {float32(-123457), float32(3.14159)},
			3: {float32(3.40282e38), float32(1.17549e-38)},
			4: {nil, float32(0.1)},
			5: {float32(7654320), float32(0.123457)},
		}, pullSnapshot(t, shared.InternalVersion_MySQLSnapshotExactFloat-1))
	})

	t.Run("cdc", func(t *testing.T) {
		pullDone := concurrency.NewLatch[error]()
		go func() {
			pullDone.Set(connector.PullRecords(ctx, shared.CatalogPool{}, otelManager, req))
		}()
		rows := make(map[int32][2]any)
		for record := range req.RecordStream.GetRecords() {
			var items model.RecordItems
			switch r := record.(type) {
			case *model.InsertRecord[model.RecordItems]:
				items = r.Items
			case *model.UpdateRecord[model.RecordItems]:
				items = r.NewItems
			default:
				require.Failf(t, "unexpected record", "%T", record)
			}
			id := items.GetColumnValue("id").Value().(int32)
			rows[id] = [2]any{items.GetColumnValue("Val").Value(), items.GetColumnValue("Required").Value()}
		}
		require.NoError(t, pullDone.Wait())
		require.Equal(t, exact, rows)
	})
}
