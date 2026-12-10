package e2e

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/testutil"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type ClickHouseSuite struct {
	t         *testing.T
	source    SuiteSource
	s3Helper  *S3TestHelper
	connector *connclickhouse.ClickHouseConnector
	catalog   shared.CatalogPool
	suffix    string
	cluster   bool
}

func (s ClickHouseSuite) S3Helper() *S3TestHelper {
	return s.s3Helper
}

func (s ClickHouseSuite) T() *testing.T {
	return s.t
}

func (s ClickHouseSuite) Connector() connectors.Connector {
	return s.source.Connector()
}

func (s ClickHouseSuite) Source() SuiteSource {
	return s.source
}

func (s ClickHouseSuite) DestinationConnector() connectors.Connector {
	return s.connector
}

func (s ClickHouseSuite) Suffix() string {
	return s.suffix
}

func (s ClickHouseSuite) IsCluster() bool {
	return s.cluster
}

func (s ClickHouseSuite) Catalog() shared.CatalogPool {
	return s.catalog
}

func (s ClickHouseSuite) Peer() *protos.Peer {
	dbname := "e2e_test_" + s.suffix
	if s.cluster {
		ret := &protos.Peer{
			Name: AddSuffix(s, dbname),
			Type: protos.DBType_CLICKHOUSE,
			Config: &protos.Peer_ClickhouseConfig{
				ClickhouseConfig: &protos.ClickhouseConfig{
					Host:       testutil.ClickHouseTestHost(),
					Port:       testutil.ClickHouseTestPort(),
					Database:   dbname,
					DisableTls: true,
					S3:         s.s3Helper.S3Config,
					Cluster:    "cicluster",
					Replicated: false,
				},
			},
		}
		CreatePeer(s.t, ret)
		return ret
	} else {
		return s.PeerForDatabase(dbname)
	}
}

func (s ClickHouseSuite) PeerForDatabase(dbname string) *protos.Peer {
	ret := &protos.Peer{
		Name: AddSuffix(s, dbname),
		Type: protos.DBType_CLICKHOUSE,
		Config: &protos.Peer_ClickhouseConfig{
			ClickhouseConfig: &protos.ClickhouseConfig{
				Host:       testutil.ClickHouseTestHost(),
				Port:       testutil.ClickHouseTestPort(),
				Database:   dbname,
				DisableTls: true,
				S3:         s.s3Helper.S3Config,
			},
		},
	}
	CreatePeer(s.t, ret)
	return ret
}

func (s ClickHouseSuite) DestinationTable(table string) string {
	return table
}

func (s ClickHouseSuite) Teardown(ctx context.Context) {
	require.NoError(s.t, s.s3Helper.CleanUp(ctx))
	s.source.Teardown(s.t, ctx, s.Suffix())
	require.NoError(s.t, s.connector.Close())
}

type TestClickHouseColumn struct {
	Name string
	Type string
}

// CreateRMTTable creates a ReplacingMergeTree table with the given name and columns.
func (s ClickHouseSuite) CreateRMTTable(tableName string, columns []TestClickHouseColumn, orderingKey string) error {
	ch, err := connclickhouse.Connect(s.t.Context(), nil, s.Peer().GetClickhouseConfig())
	if err != nil {
		return err
	}
	defer ch.Close()

	columnStrings := make([]string, len(columns))
	for i, col := range columns {
		columnStrings[i] = fmt.Sprintf("`%s` %s", col.Name, col.Type)
	}

	// Join the column definitions into a single string
	columnStr := strings.Join(columnStrings, ", ")

	// Create the table with ReplacingMergeTree engine
	onCluster := ""
	if s.cluster {
		onCluster = " ON CLUSTER cicluster"
	}
	createTableQuery := fmt.Sprintf("CREATE TABLE `%s`%s (%s) ENGINE = ReplacingMergeTree() ORDER BY `%s`",
		tableName, onCluster, columnStr, orderingKey)
	return ch.Exec(s.t.Context(), createTableQuery)
}

func (s ClickHouseSuite) DropTable(tableName string) error {
	ch, err := connclickhouse.Connect(s.t.Context(), nil, s.Peer().GetClickhouseConfig())
	if err != nil {
		return err
	}
	defer ch.Close()

	dropTableQuery := fmt.Sprintf("DROP TABLE IF EXISTS `%s`", tableName)
	return ch.Exec(s.t.Context(), dropTableQuery)
}

func (s ClickHouseSuite) GetRows(table string, cols string) (*model.QRecordBatch, error) {
	peer := s.Peer()
	ch, err := connclickhouse.Connect(s.t.Context(), nil, peer.GetClickhouseConfig())
	if err != nil {
		return nil, err
	}
	defer ch.Close()

	var rows driver.Rows
	var rowsErr error
	if strings.HasPrefix(table, "_peerdb_raw") {
		rows, rowsErr = s.queryRawTable(ch, table, cols)
	} else {
		// Remove this setting once clickhouse-go supports ClickHouse 26.10+ native JSON serialization.
		rows, rowsErr = ch.Query(
			clickhouse.Context(s.t.Context(), clickhouse.WithSettings(clickhouse.Settings{
				"output_format_native_use_flattened_dynamic_and_json_serialization": 1,
			})),
			fmt.Sprintf(`SELECT %s FROM "%s" FINAL WHERE _peerdb_is_deleted = 0 ORDER BY 1 SETTINGS use_query_cache = false`, cols, table),
		)
	}
	if rowsErr != nil {
		return nil, rowsErr
	}
	defer rows.Close()

	batch := &model.QRecordBatch{}
	colTypes := rows.ColumnTypes()
	scanTypes := make([]reflect.Type, len(colTypes))
	tableSchema, err := connclickhouse.GetTableSchemaForTable(&protos.TableMapping{SourceTableIdentifier: table}, colTypes)
	if err != nil {
		return nil, err
	}

	for idx, ty := range colTypes {
		fieldDesc := tableSchema.Columns[idx]
		scanTypes[idx] = ty.ScanType()
		batch.Schema.Fields = append(batch.Schema.Fields, types.QField{
			Name:      ty.Name(),
			Type:      types.QValueKind(fieldDesc.Type),
			Precision: 0,
			Scale:     0,
			Nullable:  fieldDesc.Nullable,
		})
	}

	for rows.Next() {
		// Allocate fresh scan targets per row: clickhouse-go does not reset a
		// nullable destination to nil when scanning a NULL, so a reused buffer
		// would make a NULL row inherit the previous row's value.
		row := make([]any, len(scanTypes))
		for idx, st := range scanTypes {
			row[idx] = reflect.New(st).Interface()
		}
		if err := rows.Scan(row...); err != nil {
			return nil, err
		}
		qrow := make([]types.QValue, 0, len(row))
		for idx, val := range row {
			switch v := val.(type) {
			case **string:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindString))
				} else {
					qrow = append(qrow, types.QValueString{Val: **v})
				}
			case *string:
				qrow = append(qrow, types.QValueString{Val: *v})
			case *[]string:
				qrow = append(qrow, types.QValueArrayString{Val: *v})
			case **int8:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindInt8))
				} else {
					qrow = append(qrow, types.QValueInt8{Val: **v})
				}
			case *int8:
				qrow = append(qrow, types.QValueInt8{Val: *v})
			case **int16:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindInt16))
				} else {
					qrow = append(qrow, types.QValueInt16{Val: **v})
				}
			case *int16:
				qrow = append(qrow, types.QValueInt16{Val: *v})
			case **int32:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindInt32))
				} else {
					qrow = append(qrow, types.QValueInt32{Val: **v})
				}
			case *int32:
				qrow = append(qrow, types.QValueInt32{Val: *v})
			case *[]int32:
				qrow = append(qrow, types.QValueArrayInt32{Val: *v})
			case *[]int64:
				qrow = append(qrow, types.QValueArrayInt64{Val: *v})
			case *[]bool:
				qrow = append(qrow, types.QValueArrayBoolean{Val: *v})
			case **int64:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindInt64))
				} else {
					qrow = append(qrow, types.QValueInt64{Val: **v})
				}
			case *int64:
				qrow = append(qrow, types.QValueInt64{Val: *v})
			case **time.Time:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindTimestamp))
				} else {
					qrow = append(qrow, types.QValueTimestamp{Val: **v})
				}
			case **time.Duration:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindTime))
				} else {
					qrow = append(qrow, types.QValueTime{Val: **v})
				}
			case **uint8:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindUInt8))
				} else {
					qrow = append(qrow, types.QValueUInt8{Val: **v})
				}
			case *uint8:
				qrow = append(qrow, types.QValueUInt8{Val: *v})
			case **uint16:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindUInt16))
				} else {
					qrow = append(qrow, types.QValueUInt16{Val: **v})
				}
			case *uint16:
				qrow = append(qrow, types.QValueUInt16{Val: *v})
			case **uint32:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindUInt32))
				} else {
					qrow = append(qrow, types.QValueUInt32{Val: **v})
				}
			case *uint32:
				qrow = append(qrow, types.QValueUInt32{Val: *v})
			case **uint64:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindUInt64))
				} else {
					qrow = append(qrow, types.QValueUInt64{Val: **v})
				}
			case *uint64:
				qrow = append(qrow, types.QValueUInt64{Val: *v})
			case **big.Int:
				if batch.Schema.Fields[idx].Type == types.QValueKindInt256 {
					qrow = append(qrow, types.QValueInt256{Val: *v})
				} else {
					qrow = append(qrow, types.QValueUInt256{Val: *v})
				}
			case *time.Time:
				qrow = append(qrow, types.QValueTimestamp{Val: *v})
			case *time.Duration:
				qrow = append(qrow, types.QValueTime{Val: *v})
			case *[]time.Time:
				qrow = append(qrow, types.QValueArrayTimestamp{Val: *v})
			case **decimal.Decimal:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindNumeric))
				} else {
					qrow = append(qrow, types.QValueNumeric{Val: **v})
				}
			case *decimal.Decimal:
				qrow = append(qrow, types.QValueNumeric{Val: *v})
			case *[]decimal.Decimal:
				qrow = append(qrow, types.QValueArrayNumeric{Val: *v})
			case **bool:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindBoolean))
				} else {
					qrow = append(qrow, types.QValueBoolean{Val: **v})
				}
			case *bool:
				qrow = append(qrow, types.QValueBoolean{Val: *v})
			case **float32:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindFloat32))
				} else {
					qrow = append(qrow, types.QValueFloat32{Val: **v})
				}
			case *float32:
				qrow = append(qrow, types.QValueFloat32{Val: *v})
			case *[]float32:
				qrow = append(qrow, types.QValueArrayFloat32{Val: *v})
			case **float64:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindFloat64))
				} else {
					qrow = append(qrow, types.QValueFloat64{Val: **v})
				}
			case *float64:
				qrow = append(qrow, types.QValueFloat64{Val: *v})
			case *[]float64:
				qrow = append(qrow, types.QValueArrayFloat64{Val: *v})
			case **uuid.UUID:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindUUID))
				} else {
					qrow = append(qrow, types.QValueUUID{Val: **v})
				}
			case *uuid.UUID:
				qrow = append(qrow, types.QValueUUID{Val: *v})
			case *[]uuid.UUID:
				qrow = append(qrow, types.QValueArrayUUID{Val: *v})
			case **chcol.JSON:
				if *v == nil {
					qrow = append(qrow, types.QValueNull(types.QValueKindJSON))
				} else {
					jsonb, err := (**v).MarshalJSON()
					if err != nil {
						return nil, err
					}
					qrow = append(qrow, types.QValueJSON{Val: string(jsonb)})
				}
			case *chcol.JSON:
				jsonb, err := (*v).MarshalJSON()
				if err != nil {
					return nil, err
				}
				qrow = append(qrow, types.QValueJSON{Val: string(jsonb)})
			case *[]chcol.JSON:
				// an array of JSON column, read back as one JSON array
				elems := make([]*chcol.JSON, len(*v))
				for i := range *v {
					elems[i] = &(*v)[i]
				}
				text, err := jsonArrayText(elems)
				if err != nil {
					return nil, err
				}
				qrow = append(qrow, types.QValueArrayJSON{Val: text})
			case *[]*chcol.JSON:
				// an array of nullable JSON column, read back as one JSON array with a NULL element as null
				text, err := jsonArrayText(*v)
				if err != nil {
					return nil, err
				}
				qrow = append(qrow, types.QValueArrayJSON{Val: text})
			default:
				return nil, fmt.Errorf("cannot convert %T to types", v)
			}
		}
		batch.Records = append(batch.Records, qrow)
	}

	return batch, rows.Err()
}

// jsonArrayText renders the elements of an array-of-JSON column as one JSON array, a NULL element as null.
func jsonArrayText(elems []*chcol.JSON) (string, error) {
	texts := make([]string, len(elems))
	for i, elem := range elems {
		if elem == nil {
			texts[i] = "null"
			continue
		}
		jsonb, err := elem.MarshalJSON()
		if err != nil {
			return "", err
		}
		texts[i] = string(jsonb)
	}
	return "[" + strings.Join(texts, ",") + "]", nil
}

// GetColumnType returns the ClickHouse type of a column on a destination table as reported by system.columns.
func (s ClickHouseSuite) GetColumnType(table string, column string) (string, error) {
	ch, err := connclickhouse.Connect(s.t.Context(), nil, s.Peer().GetClickhouseConfig())
	if err != nil {
		return "", err
	}
	defer ch.Close()

	var columnType string
	err = ch.QueryRow(s.t.Context(),
		"SELECT type FROM system.columns WHERE database = $1 AND table = $2 AND name = $3",
		s.connector.Config.Database, table, column,
	).Scan(&columnType)
	if err != nil {
		return "", fmt.Errorf("failed to look up type of %s.%s: %w", table, column, err)
	}
	return columnType, nil
}

// CountNonDeletedRows returns the number of rows in table where _peerdb_is_deleted = 0.
// Unlike GetRows it does not use FINAL, so it works for engines that reject FINAL (e.g. MergeTree).
func (s ClickHouseSuite) CountNonDeletedRows(table string) (int, error) {
	ch, err := connclickhouse.Connect(s.t.Context(), nil, s.Peer().GetClickhouseConfig())
	if err != nil {
		return 0, err
	}
	defer ch.Close()
	var count uint64
	err = ch.QueryRow(s.t.Context(),
		fmt.Sprintf(`SELECT count() FROM "%s" WHERE _peerdb_is_deleted = 0 SETTINGS use_query_cache = false`, table),
	).Scan(&count)
	return int(count), err
}

func (s ClickHouseSuite) queryRawTable(conn clickhouse.Conn, table string, cols string) (driver.Rows, error) {
	return conn.Query(
		s.t.Context(),
		fmt.Sprintf(`SELECT %s FROM "%s" ORDER BY 1 SETTINGS use_query_cache = false`, cols, table),
	)
}

// CreateSlowInsertViaMV attaches a materialized view to tableName that makes every insert into it takes sleepSeconds
func (s ClickHouseSuite) CreateSlowInsertViaMV(tableName string, sleepSeconds int) (func(), error) {
	ch, err := connclickhouse.Connect(s.t.Context(), nil, s.Peer().GetClickhouseConfig())
	if err != nil {
		return nil, err
	}
	mvName := fmt.Sprintf(`"%s_slow_insert_mv"`, tableName)
	if err := ch.Exec(s.t.Context(), fmt.Sprintf(
		`CREATE MATERIALIZED VIEW %s ENGINE = Null AS SELECT * FROM "%s"
		WHERE 0 IN (SELECT number FROM numbers(%d) WHERE sleepEachRow(1) = 0 SETTINGS max_block_size = 1)`,
		mvName, tableName, sleepSeconds)); err != nil {
		ch.Close()
		return nil, err
	}
	cleanup := func() {
		defer ch.Close()
		// drop before killing: an INSERT started between a kill and a later drop would keep the view and never be killed
		require.NoError(s.t, ch.Exec(s.t.Context(), "DROP VIEW IF EXISTS "+mvName))
		rows, err := ch.Query(s.t.Context(), fmt.Sprintf(
			`KILL QUERY WHERE current_database = currentDatabase() AND query ILIKE 'INSERT INTO%%%s%%' SYNC`, tableName))
		// ClickHouse 26.11+ throws NOTHING_TO_KILL when nothing matches (kill_throw_if_noop)
		if chErr, ok := errors.AsType[*clickhouse.Exception](err); ok && chErr.Code == 785 {
			err = nil
		} else if err == nil {
			rows.Close()
		}
		require.NoError(s.t, err)
	}
	return cleanup, nil
}

func SetupClickHouseSuite[TSource SuiteSource](
	t *testing.T,
	cluster bool,
	setupSource func(*testing.T) (TSource, string, error),
) func(*testing.T) ClickHouseSuite {
	t.Helper()
	return func(t *testing.T) ClickHouseSuite {
		t.Helper()

		source, suffix, err := setupSource(t)
		require.NoError(t, err, "failed to setup postgres")

		s3Helper, err := NewS3TestHelper(t.Context(), Minio)
		require.NoError(t, err, "failed to setup S3")

		s := ClickHouseSuite{
			t:        t,
			source:   SuiteSource(source),
			suffix:   suffix,
			s3Helper: s3Helper,
			cluster:  cluster,
		}

		ch, err := connclickhouse.Connect(t.Context(), nil, s.PeerForDatabase("default").GetClickhouseConfig())
		require.NoError(t, err, "failed to connect to clickhouse")
		if cluster {
			err = ch.Exec(t.Context(), "CREATE DATABASE e2e_test_"+suffix+" ON CLUSTER cicluster")
		} else {
			err = ch.Exec(t.Context(), "CREATE DATABASE e2e_test_"+suffix)
		}
		require.NoError(t, err, "failed to create clickhouse database")

		connector, err := connclickhouse.NewClickHouseConnector(t.Context(), nil, s.Peer().GetClickhouseConfig())
		require.NoError(t, err)
		s.connector = connector

		catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(t.Context())
		require.NoError(t, err, "failed to get catalog connection pool")
		s.catalog = catalogPool

		return s
	}
}
