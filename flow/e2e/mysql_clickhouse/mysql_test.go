//go:build tilt

package mysql_clickhouse

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	rand "math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/connectors"
	connclickhouse "github.com/PeerDB-io/peerdb/flow/connectors/clickhouse"
	e2e "github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/clickhouse"
	mysql_validation "github.com/PeerDB-io/peerdb/flow/pkg/mysql"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

type MySQLClickHouseSuite struct {
	e2e.ClickHouseSuite
}

func mysqlUsesOrdinals(source *e2e.MySqlSource) bool {
	return source.Config.Flavor == protos.MySqlFlavor_MYSQL_MYSQL &&
		source.Config.ReplicationMechanism == protos.MySqlReplicationMechanism_MYSQL_FILEPOS
}

// mysqlAddColumnCase describes one ADD COLUMN test case: a column name, its DDL type, and a
// literal value to insert into it.
type mysqlAddColumnCase struct{ name, def, val string }

// mysqlAddColumnTestCases returns a broad spectrum of MySQL/MariaDB column types, shared between
// the DDL-based ADD COLUMN path (Test_MySQL_AlterTableAddColumnTypes) and the binlog-metadata-only
// ADD COLUMN path (Test_MySQL_GhOst_AddColumnTypes), so both exercise identical type coverage.
func mysqlAddColumnTestCases(flavor protos.MySqlFlavor) []mysqlAddColumnCase {
	cols := []mysqlAddColumnCase{
		// Integer widths: the signed minimum and unsigned maximum pin width + signedness.
		{"c_tinyint", "TINYINT", "-128"},
		{"c_tinyint_u", "TINYINT UNSIGNED", "255"},
		{"c_bool", "TINYINT(1)", "1"},
		{"c_smallint", "SMALLINT", "-32768"},
		{"c_smallint_u", "SMALLINT UNSIGNED", "65535"},
		{"c_mediumint", "MEDIUMINT", "-8388608"},
		{"c_mediumint_u", "MEDIUMINT UNSIGNED", "16777215"},
		{"c_int", "INT", "-2147483648"},
		{"c_int_u", "INT UNSIGNED", "4294967295"},
		{"c_bigint", "BIGINT", "-9223372036854775808"},
		{"c_bigint_u", "BIGINT UNSIGNED", "18446744073709551615"},
		{"c_integer", "INTEGER", "7"}, // synonym; normalizes to int through the parser
		// Approximate + exact numeric.
		{"c_float", "FLOAT", "1.5"},
		{"c_double", "DOUBLE PRECISION", "2.5"}, // synonym; normalizes to double
		{"c_decimal", "DECIMAL(10,2)", "123.45"},
		{"c_decimal_big", "DECIMAL(60,3)", "780780780.780"},
		// Bit.
		{"c_bit", "BIT(20)", "b'11100011100011100011'"},
		// Date and time.
		{"c_date", "DATE", "'2020-01-02'"},
		{"c_datetime", "DATETIME(3)", "'2020-01-02 03:04:05.678'"},
		{"c_timestamp", "TIMESTAMP(6)", "'2020-01-02 03:04:05.678901'"},
		{"c_time", "TIME", "'13:14:15'"},
		{"c_year", "YEAR", "2021"},
		// Strings.
		{"c_char", "CHAR(10)", "'abc'"},
		{"c_varchar", "VARCHAR(20)", "'hello world'"},
		{"c_text", "TEXT", "'some text'"},
		{"c_enum", "ENUM('a','b','c')", "'b'"},
		{"c_set", "SET('x','y','z')", "'x,z'"},
		// Binary. BINARY(4) holds exactly 4 bytes, so there is no trailing-zero padding to
		// reconcile (that case has its own test, Test_MySQL_Binary_Trailing_Zeros).
		{"c_binary", "BINARY(4)", "'abcd'"},
		{"c_varbinary", "VARBINARY(10)", "'binblob'"},
		{"c_blob", "BLOB", "'someblob'"},
		// JSON.
		{"c_json", "JSON", `'{"a":2}'`},
	}

	// MariaDB-specific alias spellings the TiDB parser normalizes to a supported canonical type.
	// These mirror the MariaDB synonyms in TestAlterTableTypes; they are valid DDL on MariaDB but
	// not (all) on MySQL, so they only run on MariaDB flavor.
	if flavor == protos.MySqlFlavor_MYSQL_MARIA {
		cols = append(cols, []mysqlAddColumnCase{
			// Integer synonyms INT1..INT8 / MIDDLEINT map to the sized integer.
			{"c_int1", "INT1", "100"},               // -> tinyint
			{"c_int2", "INT2", "30000"},             // -> smallint
			{"c_int3", "INT3", "8000000"},           // -> mediumint
			{"c_int4", "INT4", "2000000000"},        // -> int
			{"c_int8", "INT8", "9000000000000000"},  // -> bigint
			{"c_middleint", "MIDDLEINT", "8000000"}, // -> mediumint
			// Exact-numeric synonyms normalize to decimal.
			{"c_dec", "DEC(10,2)", "123.45"},
			{"c_fixed", "FIXED(10,2)", "678.90"},
			// Approximate-numeric synonym normalizes to double.
			{"c_real", "REAL", "3.14159"},
			// Char synonyms normalize to char.
			{"c_nchar", "NCHAR(10)", "'nchar'"},
			{"c_national_char", "NATIONAL CHAR(10)", "'natchar'"},
			// Varchar synonyms normalize to varchar.
			{"c_nvarchar", "NVARCHAR(20)", "'nvarchar val'"},
			{"c_char_varying", "CHAR VARYING(20)", "'char varying'"},
			{"c_varcharacter", "VARCHARACTER(20)", "'varcharacter'"},
			{"c_national_varchar", "NATIONAL VARCHAR(20)", "'nat varchar'"},
			// LONG / LONG VARCHAR normalize to mediumtext.
			{"c_long", "LONG", "'long text'"},
			{"c_long_varchar", "LONG VARCHAR", "'long varchar text'"},
		}...)
	}

	return cols
}

func (s MySQLClickHouseSuite) Test_UnsignedMySQL() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_unsigned"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_unsigned"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`CREATE TABLE %s (
		id serial primary key,
		i8 tinyint, u8 tinyint unsigned,
		i16 smallint, u16 smallint unsigned,
		i24 mediumint zerofill, u24 mediumint unsigned,
		i32 int, u32 int unsigned zerofill,
		i64 bigint, u64 bigint unsigned,
		d decimal(7, 6), b boolean
	)`, srcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`insert into %s
		(i8,u8,i16,u16,i24,u24,i32,u32,i64,u64,d,b)
		values (-1, 200, -2, 40000, -3, 10000000, -4, 3000000000, %d, %d, 3.141592,true)
	`, srcFullName, int64(math.MinInt64), uint64(math.MaxUint64))))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      srcFullName,
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,i8,u8,i16,u16,i24,u24,i32,u32,i64,u64,d,b")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`insert into %s
		(i8,u8,i16,u16,i24,u24,i32,u32,i64,u64,d,b)
		values (-1, 200, -2, 40000, -3, 10000000, -4, 3000000000, %d, %d, 3.141592,false)
	`, srcFullName, int64(math.MinInt64), uint64(math.MaxUint64))))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,i8,u8,i16,u16,i24,u24,i32,u32,i64,u64,d,b")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_MyISAM_NonTransactional() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_myisam"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_myisam"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`CREATE TABLE %s (
		id int primary key,
		val text
	) ENGINE=MyISAM`, srcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s (id, val) VALUES (1, 'snapshot')`, srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      srcFullName,
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial snapshot", srcTableName, dstTableName, "id,val")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s (id, val) VALUES (2, 'cdc-insert')`, srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`UPDATE %s SET val = 'cdc-update' WHERE id = 1`, srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`DELETE FROM %s WHERE id = 2`, srcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc changes", srcTableName, dstTableName, "id,val")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_MariaDB_CompressedColumn_Rejected() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor != protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("column compression is a MariaDB-only feature")
	}

	srcTableName := "test_compressed"
	srcFullName := e2e.AttachSchema(s, srcTableName)

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`CREATE TABLE %s (
		id int primary key,
		val text COMPRESSED,
		plain text
	)`, srcFullName)))

	mapping := []*protos.TableMapping{{
		SourceTableIdentifier:      srcFullName,
		DestinationTableIdentifier: srcTableName,
	}}

	// The compressed column is rejected with an actionable error.
	err := mySource.ValidateMirrorSource(s.T().Context(), &protos.FlowConnectionConfigsCore{
		TableMappings:     mapping,
		DoInitialSnapshot: true,
	})
	require.ErrorContains(s.T(), err, "COMPRESSED")

	// Excluding the column does not help: go-mysql cannot decode it from the binlog, so CDC would
	// fail anyway. Validation rejects it regardless of exclusion.
	mapping[0].Exclude = []string{"val"}
	err = mySource.ValidateMirrorSource(s.T().Context(), &protos.FlowConnectionConfigsCore{
		TableMappings:     mapping,
		DoInitialSnapshot: true,
	})
	require.ErrorContains(s.T(), err, "COMPRESSED")
}

func (s MySQLClickHouseSuite) Test_MariaDB_CompressedColumn_AddedMidCDC() {
	if s.IsCluster() {
		s.T().Skip("source-side compressed column coverage does not need to run against ClickHouse cluster")
	}
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor != protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("column compression is a MariaDB-only feature")
	}
	dstTableName := "compressed_columns"

	// first exercise validation failure if a table already has a compressed column
	tableWithCompressedColumn := e2e.AttachSchema(s, "table_with_compressed_column")
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, name TEXT COMPRESSED)`, tableWithCompressedColumn,
	)))
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      tableWithCompressedColumn,
		TableNameMapping: map[string]string{tableWithCompressedColumn: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	client, err := e2e.NewApiClient()
	require.NoError(s.T(), err)
	_, err = client.CreateCDCFlow(s.T().Context(), &protos.CreateCDCFlowRequest{ConnectionConfigs: flowConnConfig})
	require.Error(s.T(), err)

	// now exercise compressed column added mid cdc
	srcTableName := "compressed_mid_cdc"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	notInPipeFullName := e2e.AttachSchema(s, "compressed_mid_cdc_not_in_pipe")

	// The table starts without a compressed column, so mirror creation validation passes.
	tables := []string{srcFullName, notInPipeFullName}
	for _, t := range tables {
		require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
			`CREATE TABLE %s (id INT PRIMARY KEY, name TEXT)`, t,
		)))
		require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
			`INSERT INTO %s (id, name) VALUES (1, 'snapshot')`, t,
		)))
	}

	connectionGen = e2e.FlowConnectionGenerationConfig{
		FlowJobName:      srcFullName,
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig = connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
	require.NoError(s.T(), err)

	e2e.EnvWaitForCount(env, s, "waiting on initial snapshot", dstTableName, "id,name", 1)
	// Seeing the snapshot row at the destination does not guarantee that the CDC activity has
	// started. Prove that CDC is consuming this source before introducing the unsupported type.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name) VALUES (2, 'cdc-ready')`, srcFullName,
	)))

	// add compressed column to a table excluded from the pipe
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN val TEXT COMPRESSED`, notInPipeFullName,
	)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name, val) VALUES (3, 'cdc', 'compressed value')`, notInPipeFullName,
	)))

	// insert a row into tracked table and make sure it was replicated
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name) VALUES (3, 'works-after-unrelated-table-column-addition')`, srcFullName,
	)))
	e2e.EnvWaitForCount(env, s, "waiting for CDC to replicate this new row", dstTableName, "id,name", 3)

	// add compressed column to pipe table
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`ALTER TABLE %s ADD COLUMN val TEXT COMPRESSED`, srcFullName,
	)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name, val) VALUES (4, 'cdc', 'compressed value')`, srcFullName,
	)))

	e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for compressed column error", func() bool {
		count, err := e2e.GetLogCount(s.T().Context(), catalogPool, flowConnConfig.FlowJobName, "error", "cannot be replicated via CDC")
		if err != nil {
			s.T().Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	})

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MariaDB_CompressedColumn_Snapshot() {
	if s.IsCluster() {
		s.T().Skip("source-side compressed column coverage does not need to run against ClickHouse cluster")
	}
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor != protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("column compression is a MariaDB-only feature")
	}

	srcTableName := "compressed_snapshot"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "compressed_snapshot_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, name TEXT COMPRESSED)`, srcFullName,
	)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name) VALUES (1, 'snapshot')`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      srcFullName,
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	// skip validation to make sure mirror creation passes
	flowConnConfig.SkipValidation = new(true)

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
	require.NoError(s.T(), err)

	e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for compressed column error during snapshot setup", func() bool {
		count, err := e2e.GetLogCount(s.T().Context(), catalogPool, flowConnConfig.FlowJobName, "error", "COMPRESSED columns are not supported")
		if err != nil {
			s.T().Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	})

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Time() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_datetime"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_datetime_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			"key" TEXT NOT NULL,
			d DATE NOT NULL,
			dt DATETIME NOT NULL,
			tm TIMESTAMP(6) NOT NULL,
			t TIME NOT NULL,
			y YEAR NOT NULL
		)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",d,dt,tm,t,y) VALUES
		('init','1935-01-01','1953-02-02 12:01:02','1973-02-02 13:01:02.123','14:21.654321',1935),
		('init','0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00.000','00:00',0),
		('init','2000-01-00','2000-00-01 00:00:00','2000-01-01 00:00:00.000','-800:0:1',2155)`,
		quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,\"key\",d,dt,tm,t,y")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",d,dt,tm,t,y) VALUES
		('cdc','1935-01-01','1953-02-02 12:01:02','1973-02-02 13:01:02.123','14:21.654321',1935),
		('cdc','0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00.000','00:00',0),
		('cdc','2000-01-00','2000-00-01 00:00:00','2000-01-01 00:00:00.000','-800:0:1',2155)`,
		quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,\"key\",d,dt,tm,t,y")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Bit() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_bit"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_bit_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			"key" TEXT NOT NULL,
			b1 bit(1) NOT NULL,
			b20 bit(20) NOT NULL
		)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",b1,b20) VALUES
		('init',b'1',b'11100011100011100011'), ('init',b'0',b'00011100011100011100')`, quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,\"key\",b1,b20")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",b1,b20) VALUES
		('cdc','1','11100011100011100011'), ('cdc','0','00011100011100011100')`, quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,\"key\",b1,b20")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Blobs() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_blobs"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_blobs_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			k TEXT NOT NULL,
			tb tinyblob NOT NULL,
			mb mediumblob NOT NULL,
			lb longblob NOT NULL,
			bi binary(6) NOT NULL,
			vb varbinary(100) NOT NULL,
			tt tinytext NOT NULL,
			mt mediumtext NOT NULL,
			lt longtext NOT NULL,
			ch char(4) NOT NULL,
			vc varchar(100) NOT NULL,
			js json NOT NULL
		)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s (k,tb,mb,lb,bi,vb,tt,mt,lt,ch,vc,js) VALUES
		('init','tinyblob','mediumblob','longblob','binary','varbinary',
		'tinytext','mediumtext','longtext','char','varchar','{"a":2}')`, quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,k,tb,mb,lb,vb,bi,tt,mt,lt,ch,vc,js")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s (k,tb,mb,lb,bi,vb,tt,mt,lt,ch,vc,js) VALUES
		('cdc','tinyblob','mediumblob','longblob','binary','varbinary',
		'tinytext','mediumtext','longtext','char','varchar','{"a":2}')`, quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,k,tb,mb,lb,bi,vb,tt,mt,lt,ch,vc,js")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_JSON_SnapshotCDCConsistency() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	// MySQL stores JSON in a native binary form and re-serializes it to a compact,
	// whitespace-stripped text; MariaDB's JSON type is plain LONGTEXT stored verbatim, so
	// the exact-representation checks below only hold on MySQL.
	nativeJSON := mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MYSQL

	srcTableName := "test_json_repr"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_json_repr_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id serial PRIMARY KEY,
			js json NOT NULL
		)`, srcFullName)))

	variants := []struct {
		val         string
		expectExact string
	}{
		// key order: shorter key sorts after longer one
		{val: `{"z": 1, "aa": 2}`},
		{val: `{"b": 2, "a": 1}`}, // key order: reversed on storage
		// nested object key order + array order preserved
		{val: `{"n": [3, 1, 2], "obj": {"y": 1, "x": 2}}`},
		{val: `{"s": "a, b: c"}`}, // whitespace inside strings is preserved
		// non-whole doubles that render identically in both paths
		{val: `{"pi": 3.14, "half": 0.5, "neg": -2.5}`},
		{val: `{"big": 1234567890123456789}`, expectExact: `{"big":1234567890123456789}`},         // 19-digit int64: float64 rounds to ...6800
		{val: `{"maxsafe": 9007199254740993}`, expectExact: `{"maxsafe":9007199254740993}`},       // 2^53+1: float64 drops the low bit (...992)
		{val: `{"negbig": -1234567890123456789}`, expectExact: `{"negbig":-1234567890123456789}`}, // sign preserved at full precision
		{
			val:         `{"mix": [1234567890123456789, -9007199254740993, 9007199254740993]}`, // same hazards inside an array
			expectExact: `{"mix":[1234567890123456789,-9007199254740993,9007199254740993]}`,
		},
	}

	insertVariants := func() {
		for _, v := range variants {
			require.NoError(s.T(), s.Source().Exec(s.T().Context(),
				fmt.Sprintf(`INSERT INTO %s (js) VALUES ('%s')`, srcFullName, v.val)))
		}
	}

	insertVariants()

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting for initial snapshot", dstTableName, "id", len(variants))

	insertVariants()

	e2e.EnvWaitForCount(env, s, "waiting for cdc", dstTableName, "id", 2*len(variants))

	// GetRows orders by id, so snapshot rows (ids 1..N) come first, then CDC rows (N+1..2N);
	// both batches hold the same values in the same order, so row i and row i+N are the same
	// logical value read via the snapshot and CDC paths respectively.
	rows, err := s.GetRows(dstTableName, "id, js")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2*len(variants))

	for i := range variants {
		snapshotGot := fmt.Sprint(rows.Records[i][1].Value())
		cdcGot := fmt.Sprint(rows.Records[i+len(variants)][1].Value())
		require.Equal(s.T(), snapshotGot, cdcGot, "snapshot/cdc JSON representation differs for %q", variants[i].val)
		if nativeJSON && variants[i].expectExact != "" {
			require.Equal(s.T(), variants[i].expectExact, snapshotGot, "snapshot JSON not preserved faithfully for %q", variants[i].val)
			require.Equal(s.T(), variants[i].expectExact, cdcGot, "cdc JSON not preserved faithfully for %q", variants[i].val)
		}
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_JSON_SnapshotCDCConsistency_NativeJSON is the native-JSON companion to
// Test_MySQL_JSON_SnapshotCDCConsistency.
func (s MySQLClickHouseSuite) Test_MySQL_JSON_SnapshotCDCConsistency_NativeJSON() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_json_repr_native"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_json_repr_native_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id serial PRIMARY KEY,
			js json NOT NULL
		)`, srcFullName)))

	// These deliberately include the doubles that diverge in text form between the snapshot
	// and CDC paths; native JSON normalization is what makes them consistent at the destination.
	variants := []string{
		`{"pi": 3.14, "big": 1000000.5, "neg": -2.5}`, // magnitude where snapshot/CDC text forms differ
		`{"tiny": 0.000015, "huge": 150000000000.5}`,  // more exponent-crossover magnitudes
		`{"z": 1.0, "aa": 2}`,                         // key order, normalized consistently
	}

	insertVariants := func() {
		for _, v := range variants {
			require.NoError(s.T(), s.Source().Exec(s.T().Context(),
				fmt.Sprintf(`INSERT INTO %s (js) VALUES ('%s')`, srcFullName, v)))
		}
	}

	insertVariants()

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.Env = map[string]string{"PEERDB_CLICKHOUSE_ENABLE_JSON": "true"}

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting for initial snapshot", dstTableName, "id", len(variants))

	insertVariants()

	e2e.EnvWaitForCount(env, s, "waiting for cdc", dstTableName, "id", 2*len(variants))

	// Read ClickHouse's own normalized text of the JSON column so the comparison is over a
	// plain String scan target (GetRows does not scan the native JSON type directly).
	rows, err := s.GetRows(dstTableName, "id, toString(js)")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2*len(variants))

	for i := range variants {
		snapshotGot := fmt.Sprint(rows.Records[i][1].Value())
		cdcGot := fmt.Sprint(rows.Records[i+len(variants)][1].Value())
		require.Equal(s.T(), snapshotGot, cdcGot, "snapshot/cdc JSON representation differs for %q", variants[i])
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_TransactionPayloadCompression() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("binlog_transaction_compression is not supported by MariaDB")
	}
	cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogTransactionCompression)
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("only applies to mysql versions with binlog_transaction_compression")
	}

	srcTableName := "test_txn_payload"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_txn_payload_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id BIGINT PRIMARY KEY,
			val TEXT NOT NULL
		)
	`, srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Compress this session's transactions so the upcoming DML lands in the binlog as a single
	// TRANSACTION_PAYLOAD_EVENT, exercising the compressed-payload decode path in CDC.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), "SET SESSION binlog_transaction_compression = ON"))

	// Capture the binlog position, then write a large, highly compressible transaction as a single
	// multi-row INSERT so MySQL compresses it (compressed < uncompressed) into one payload event.
	posBefore, err := mySource.GetMasterPos(s.T().Context())
	require.NoError(s.T(), err)

	const rowCount = 200
	rowVal := strings.Repeat("peerdb-compressible-", 100) // ~2KB highly repetitive per row
	var insert strings.Builder
	fmt.Fprintf(&insert, "INSERT INTO %s (id, val) VALUES ", srcFullName)
	for i := 1; i <= rowCount; i++ {
		if i > 1 {
			insert.WriteByte(',')
		}
		fmt.Fprintf(&insert, "(%d, '%s')", i, rowVal)
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), insert.String()))

	findPayloadEndPos := func(ctx context.Context, from mysql.Position) (bool, uint32, error) {
		rs, err := mySource.Execute(ctx, fmt.Sprintf("SHOW BINLOG EVENTS IN '%s' FROM %d", from.Name, from.Pos))
		if err != nil {
			return false, 0, err
		}
		for i := range rs.Values {
			// SHOW BINLOG EVENTS columns: Log_name, Pos, Event_type, Server_id, End_log_pos, Info
			eventType, _ := rs.GetString(i, 2)
			if strings.Contains(strings.ToLower(eventType), "payload") {
				pos, _ := rs.GetInt(i, 4)
				return true, uint32(pos), nil
			}
		}
		return false, 0, nil
	}
	hasPayload, payloadEndPos, err := findPayloadEndPos(s.T().Context(), posBefore)
	require.NoError(s.T(), err)
	require.True(s.T(), hasPayload, "expected a TRANSACTION_PAYLOAD_EVENT in the binlog")

	// for GTID "SHOW BINLOG EVENTS" returns really complex format and it's different
	// across versions/flavors.
	// Therefore, we just get the latest GTID from a server instead of reading it from a binglog.
	gtidAfter, err := mySource.GetMasterGTIDSet(s.T().Context())
	require.NoError(s.T(), err)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,val")

	// Assert the payload transaction was checkpointed
	pool, err := e2e.CatalogTestAccessPool()
	require.NoError(s.T(), err)
	var lastText string
	require.NoError(s.T(), pool.QueryRow(
		s.T().Context(),
		"SELECT last_text FROM metadata_last_sync_state WHERE job_name = $1",
		flowConnConfig.FlowJobName,
	).Scan(&lastText))

	if rest, isFilePos := strings.CutPrefix(lastText, "!f:"); isFilePos {
		comma := strings.LastIndexByte(rest, ',')
		require.NotEqual(s.T(), -1, comma, "malformed file/pos offset %q", lastText)
		storedPos, parseErr := strconv.ParseUint(rest[comma+1:], 16, 32)
		require.NoError(s.T(), parseErr)
		require.GreaterOrEqual(s.T(), uint32(storedPos), payloadEndPos,
			"checkpoint did not advance past the TRANSACTION_PAYLOAD_EVENT")
	} else {
		storedSet, parseErr := mysql.ParseGTIDSet(mySource.Flavor(), lastText)
		require.NoError(s.T(), parseErr)
		require.True(s.T(), storedSet.Contain(gtidAfter),
			"checkpoint GTID set %s does not cover the committed payload transaction %s", storedSet, gtidAfter)
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_Binary_Trailing_Zeros reproduces trailing-0x00 truncation of fixed-length
// BINARY(N) columns over CDC.
//
// MySQL right-pads BINARY(N) to N bytes with 0x00. Internally this is represented
// as a binary array of length M=N-number_of_trailing(0x00). When reading from binlog these
// values need to be adapted back to N bytes based on the column type.
//
// See https://github.com/shyiko/mysql-binlog-connector-java/issues/169#issuecomment-301864569
// for a similar problem in a different project.
func (s MySQLClickHouseSuite) Test_MySQL_Binary_Trailing_Zeros() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_binary_padding"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_binary_padding_dst"

	type binaryCase struct {
		label string
		// BINARY(16) covers the common short metadata path with a 1-byte row length.
		b16InsertHex string
		b16WantHex   string
		// BINARY(255) covers the upper edge of the same metadata path without switching
		// to MySQL's 2-byte row length encoding for fixed strings longer than 255 bytes.
		// MySQL does not allow BINARY(N) with N > 255.
		b255InsertHex  string
		b255WantHex    string
		id             int
		beforeSnapshot bool
	}

	cases := []binaryCase{
		// SELECT path: correct today, included to prove snapshot and CDC agree.
		{
			id:             1,
			label:          "snapshot_trailing_zero",
			beforeSnapshot: true,
			b16InsertHex:   strings.Repeat("11", 15) + "00",
			b16WantHex:     strings.Repeat("11", 15) + "00",
			b255InsertHex:  strings.Repeat("11", 254) + "00",
			b255WantHex:    strings.Repeat("11", 254) + "00",
		},
		// CDC path: MySQL packs these shorter than their declared BINARY(N) length.
		{
			id:             2,
			label:          "cdc_trailing_zero",
			beforeSnapshot: false,
			b16InsertHex:   "21" + strings.Repeat("11", 14) + "00",
			b16WantHex:     "21" + strings.Repeat("11", 14) + "00",
			b255InsertHex:  "21" + strings.Repeat("11", 253) + "00",
			b255WantHex:    "21" + strings.Repeat("11", 253) + "00",
		},
		{
			id:             3,
			label:          "cdc_multiple_trailing_zeros",
			beforeSnapshot: false,
			b16InsertHex:   "22" + strings.Repeat("11", 11) + strings.Repeat("00", 4),
			b16WantHex:     "22" + strings.Repeat("11", 11) + strings.Repeat("00", 4),
			b255InsertHex:  "22" + strings.Repeat("11", 250) + strings.Repeat("00", 4),
			b255WantHex:    "22" + strings.Repeat("11", 250) + strings.Repeat("00", 4),
		},
		{
			id:             4,
			label:          "cdc_all_zero",
			beforeSnapshot: false,
			b16InsertHex:   strings.Repeat("00", 16),
			b16WantHex:     strings.Repeat("00", 16),
			b255InsertHex:  strings.Repeat("00", 255),
			b255WantHex:    strings.Repeat("00", 255),
		},
		{
			id:             5,
			label:          "cdc_short_insert",
			beforeSnapshot: false,
			b16InsertHex:   "41",
			b16WantHex:     "41" + strings.Repeat("00", 15),
			b255InsertHex:  "42",
			b255WantHex:    "42" + strings.Repeat("00", 254),
		},
		// Controls: interior zero bytes and non-zero tails should be preserved without extra padding.
		{
			id:             6,
			label:          "cdc_interior_zero_nonzero_tail",
			beforeSnapshot: false,
			b16InsertHex:   "FF00112233445566778899AABBCCDDEE",
			b16WantHex:     "FF00112233445566778899AABBCCDDEE",
			b255InsertHex:  "FF00" + strings.Repeat("7F", 252) + "EE",
			b255WantHex:    "FF00" + strings.Repeat("7F", 252) + "EE",
		},
	}

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY,
			label TEXT NOT NULL,
			b16 BINARY(16) NOT NULL,
			b255 BINARY(255) NOT NULL
		)
	`, quotedSrcFullName)))

	var snapshotCases []binaryCase
	var cdcCases []binaryCase
	for _, tc := range cases {
		if tc.beforeSnapshot {
			snapshotCases = append(snapshotCases, tc)
		} else {
			cdcCases = append(cdcCases, tc)
		}
	}
	snapshotValues := make([]string, 0, len(snapshotCases))
	for _, tc := range snapshotCases {
		snapshotValues = append(snapshotValues, fmt.Sprintf(
			"(%d,'%s',UNHEX('%s'),UNHEX('%s'))",
			tc.id, tc.label, tc.b16InsertHex, tc.b255InsertHex,
		))
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id,label,b16,b255) VALUES %s`, quotedSrcFullName, strings.Join(snapshotValues, ","),
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting for snapshot row", dstTableName, "id,label,b16,b255", len(snapshotCases))

	cdcValues := make([]string, 0, len(cdcCases))
	for _, tc := range cdcCases {
		cdcValues = append(cdcValues, fmt.Sprintf(
			"(%d,'%s',UNHEX('%s'),UNHEX('%s'))",
			tc.id, tc.label, tc.b16InsertHex, tc.b255InsertHex,
		))
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id,label,b16,b255) VALUES %s`, quotedSrcFullName, strings.Join(cdcValues, ","),
	)))

	e2e.EnvWaitForCount(env, s, "waiting for cdc rows", dstTableName, "id,label,b16,b255", len(cases))

	rows, err := s.GetRows(dstTableName, "id,label,b16,b255")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, len(cases), "expected all binary padding test rows")

	byLabel := make(map[string]map[string][]byte, len(rows.Records))
	for _, row := range rows.Records {
		label, ok := row[1].Value().(string)
		require.True(s.T(), ok, "label should be a string")
		byLabel[label] = make(map[string][]byte, 2)
		for _, col := range []struct {
			name string
			idx  int
		}{
			{name: "b16", idx: 2},
			{name: "b255", idx: 3},
		} {
			switch v := row[col.idx].Value().(type) {
			case string:
				byLabel[label][col.name] = []byte(v)
			case []byte:
				byLabel[label][col.name] = v
			default:
				require.Failf(s.T(), "unexpected type for binary column",
					"label=%s column=%s type=%T", label, col.name, row[col.idx].Value())
			}
		}
	}

	for _, tc := range cases {
		for _, col := range []struct {
			name    string
			wantHex string
		}{
			{name: "b16", wantHex: tc.b16WantHex},
			{name: "b255", wantHex: tc.b255WantHex},
		} {
			want, decErr := hex.DecodeString(col.wantHex)
			require.NoError(s.T(), decErr)
			gotByCol, ok := byLabel[tc.label]
			require.Truef(s.T(), ok, "missing row %q in destination", tc.label)
			got, ok := gotByCol[col.name]
			require.Truef(s.T(), ok, "missing column %q for row %q in destination", col.name, tc.label)
			require.Equalf(s.T(), want, got,
				"%s %q: MySQL stores %d bytes (%s) but ClickHouse has %d bytes (%s)",
				col.name, tc.label, len(want), col.wantHex, len(got), strings.ToUpper(hex.EncodeToString(got)))
		}
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Enum() {
	if mySource, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	} else {
		cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
		require.NoError(s.T(), err)
		if cmp < 0 {
			s.T().Skip("only applies to mysql versions with binlog_row_metadata")
		}
	}

	srcTableName := "test_my_enum"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_my_enum_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			"key" TEXT NOT NULL,
			e enum('a','b''s', 'c') NOT NULL,
			s set('a','b','c') NOT NULL
		)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",e,s) VALUES
		('init','b''s','a,b'),('init','','')`, quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,\"key\",e,s")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s ("key",e,s) VALUES
		('cdc','b''s','a,b'),('cdc','','')`, quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,\"key\",e,s")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_Enum_Set_Consistency verifies that ENUM and SET columns produce identical values
// via snapshot and CDC. On servers without binlog row metadata, both are emitted as integers
// (enum ordinal, set bitmask); otherwise as labels.
func (s MySQLClickHouseSuite) Test_MySQL_Enum_Set_Consistency() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_my_enum_set_consistency"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_my_enum_set_consistency_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			status ENUM('active', 'inactive', 'pending') NOT NULL,
			tags SET('a', 'b', 'c') NOT NULL
		)
	`, srcFullName)))

	// Insert row before snapshot
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (status, tags) VALUES ('active', 'a,b')`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Wait for snapshot row to appear in destination
	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "id,status,tags", 1)

	// Insert row via CDC — on old MySQL this comes as integer from binlog
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (status, tags) VALUES ('active', 'a,b')`, srcFullName,
	)))

	// Wait for CDC row
	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "id,status,tags", 2)

	// Verify snapshot and CDC produce the same values for both columns
	rows, err := s.GetRows(dstTableName, "id,status,tags")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2)
	require.Equal(s.T(), rows.Records[0][1].Value(), rows.Records[1][1].Value(),
		"snapshot and CDC enum values should be consistent")
	require.Equal(s.T(), rows.Records[0][2].Value(), rows.Records[1][2].Value(),
		"snapshot and CDC set values should be consistent")
	if mysqlUsesOrdinals(mySource) {
		require.EqualValues(s.T(), 1, rows.Records[0][1].Value())
		require.EqualValues(s.T(), 3, rows.Records[0][2].Value()) // 'a,b' bitmask = 1|2
	} else {
		require.Equal(s.T(), "active", rows.Records[0][1].Value())
		require.Equal(s.T(), "a,b", rows.Records[0][2].Value())
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_Enum_Set_Consistency_Version0 documents the legacy divergence: on pre-metadata
// servers, mirrors created before the enum/set-to-int versions emit labels via snapshot but
// ordinals/bitmasks via CDC. Existing mirrors deliberately keep this behavior for stability.
func (s MySQLClickHouseSuite) Test_MySQL_Enum_Set_Consistency_Version0() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_my_enum_set_consistency_v0"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_my_enum_set_consistency_v0_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			status ENUM('active', 'inactive', 'pending') NOT NULL,
			tags SET('a', 'b', 'c') NOT NULL
		)
	`, srcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (status, tags) VALUES ('active', 'a,b')`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.Env = map[string]string{"PEERDB_FORCE_INTERNAL_VERSION": strconv.FormatUint(uint64(shared.InternalVersion_First), 10)}
	flowConnConfig.Version = shared.InternalVersion_First

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "id,status,tags", 1)

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (status, tags) VALUES ('active', 'a,b')`, srcFullName,
	)))

	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "id,status,tags", 2)

	rows, err := s.GetRows(dstTableName, "id,status,tags")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2)
	require.EqualValues(s.T(), 1, rows.Records[0][0].Value())
	require.EqualValues(s.T(), 2, rows.Records[1][0].Value())
	require.Equal(s.T(), "active", rows.Records[0][1].Value())
	require.Equal(s.T(), "a,b", rows.Records[0][2].Value())
	if mysqlUsesOrdinals(mySource) {
		require.Equal(s.T(), "1", rows.Records[1][1].Value())
		require.Equal(s.T(), "3", rows.Records[1][2].Value())
	} else {
		require.Equal(s.T(), "active", rows.Records[1][1].Value())
		require.Equal(s.T(), "a,b", rows.Records[1][2].Value())
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Charset_Consistency() {
	if mySource, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	} else {
		// Transcoding relies on collation metadata in TABLE_MAP, only present with binlog_row_metadata.
		cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
		require.NoError(s.T(), err)
		if cmp < 0 {
			s.T().Skip("only applies to mysql versions with binlog_row_metadata")
		}
	}

	srcTableName := "test_my_charset"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_my_charset_dst"

	// latin1 (Windows-1252) and gbk columns: their stored bytes are NOT UTF-8.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			latin1_col VARCHAR(50) CHARACTER SET latin1 NOT NULL,
			gbk_col VARCHAR(50) CHARACTER SET gbk NOT NULL,
			latin1_enum ENUM('café', 'plain') CHARACTER SET latin1 NOT NULL,
			gbk_set SET('你好', '再见') CHARACTER SET gbk NOT NULL
		)
	`, quotedSrcFullName)))

	// Insert before snapshot. The source connection runs SET NAMES utf8mb4, so the server
	// transcodes these UTF-8 literals down into the columns' latin1/gbk storage encodings.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (latin1_col, gbk_col, latin1_enum, gbk_set) VALUES ('café', '你好', 'café', '你好,再见')`,
		quotedSrcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "id,latin1_col,gbk_col,latin1_enum,gbk_set", 1)

	// Same values via CDC (binlog path).
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (latin1_col, gbk_col, latin1_enum, gbk_set) VALUES ('café', '你好', 'café', '你好,再见')`,
		quotedSrcFullName,
	)))

	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "id,latin1_col,gbk_col,latin1_enum,gbk_set", 2)

	rows, err := s.GetRows(dstTableName, "id,latin1_col,gbk_col,latin1_enum,gbk_set")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2)

	// Snapshot (row 0) and CDC (row 1) must be byte-identical and correctly decoded.
	require.Equal(s.T(), rows.Records[0][1].Value(), rows.Records[1][1].Value(),
		"snapshot and CDC latin1 values should be consistent")
	require.Equal(s.T(), rows.Records[0][2].Value(), rows.Records[1][2].Value(),
		"snapshot and CDC gbk values should be consistent")
	require.Equal(s.T(), rows.Records[0][3].Value(), rows.Records[1][3].Value(),
		"snapshot and CDC latin1 enum values should be consistent")
	require.Equal(s.T(), rows.Records[0][4].Value(), rows.Records[1][4].Value(),
		"snapshot and CDC gbk set values should be consistent")
	require.Equal(s.T(), "café", rows.Records[1][1].Value())
	require.Equal(s.T(), "你好", rows.Records[1][2].Value())
	require.Equal(s.T(), "café", rows.Records[1][3].Value())
	require.Equal(s.T(), "你好,再见", rows.Records[1][4].Value())

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Vector() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	var createTableSQL, initialInsertSQL, cdcInsertSQL string
	switch mysource.Config.Flavor {
	case protos.MySqlFlavor_MYSQL_MYSQL:
		cmp, err := mysource.CompareServerVersion(s.T().Context(), "9.0.0")
		require.NoError(s.T(), err)
		if cmp < 0 {
			s.T().Skip("VECTOR type is only supported in MySQL 9.0+")
		}
		createTableSQL = `CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, val VECTOR)`
		initialInsertSQL = `INSERT INTO %s (val) VALUES (to_vector('[1.1,1.0]'))`
		cdcInsertSQL = `INSERT INTO %s (val) VALUES (to_vector('[2.718, 1.414]'))`
	case protos.MySqlFlavor_MYSQL_MARIA:
		cmp, err := mysource.CompareServerVersion(s.T().Context(), "11.7.0")
		require.NoError(s.T(), err)
		if cmp < 0 {
			s.T().Skip("VECTOR type is only supported in MariaDB 11.7+")
		}
		createTableSQL = `CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, val VECTOR(2))`
		initialInsertSQL = `INSERT INTO %s (val) VALUES (Vec_FromText('[1.1,1.0]'))`
		cdcInsertSQL = `INSERT INTO %s (val) VALUES (Vec_FromText('[2.718, 1.414]'))`
	default:
		require.FailNow(s.T(), fmt.Sprintf("unsupported MySQL flavor: %s", mysource.Config.Flavor))
	}

	srcTableName := "test_vector"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_vector_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(createTableSQL, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(initialInsertSQL, quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,val")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(cdcInsertSQL, quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,val")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_MariaDB_UUID_INET() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mysource.Config.Flavor != protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("UUID/INET4/INET6 are MariaDB-only types")
	}
	// INET4 is the newest of the three (MariaDB 10.10); gating on it guarantees all exist.
	cmp, err := mysource.CompareServerVersion(s.T().Context(), "10.10.0")
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("UUID/INET4/INET6 require MariaDB 10.10+")
	}

	srcTableName := "test_uuid_inet"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_uuid_inet_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s(
			id serial PRIMARY KEY,
			u uuid,
			ip4 inet4,
			ip6 inet6
		)`, srcFullName)))

	variants := []struct{ u, ip4, ip6 string }{
		{"6ccd780c-baba-1026-9564-5b8c656024db", "192.168.0.1", "2001:db8::1"},
		{"00112233-4455-6677-8899-aabbccddeeff", "10.0.0.255", "::1"},
		{"00000000-0000-0000-0000-000000000000", "0.0.0.0", "::"},
		{"ffffffff-ffff-ffff-ffff-ffffffffffff", "255.255.255.255", "2001:db8:85a3::8a2e:370:7334"},
		{"123e4567-e89b-12d3-a456-426614174000", "127.0.0.1", "fe80::1"},
	}

	insertVariants := func() {
		for _, v := range variants {
			require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
				`INSERT INTO %s (u, ip4, ip6) VALUES ('%s', '%s', '%s')`, srcFullName, v.u, v.ip4, v.ip6,
			)))
		}
	}

	insertVariants()

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting for initial snapshot", dstTableName, "id", len(variants))

	insertVariants()

	e2e.EnvWaitForCount(env, s, "waiting for cdc", dstTableName, "id", 2*len(variants))

	// GetRows orders by id, so snapshot rows (ids 1..N) come first, then CDC rows (N+1..2N);
	// both batches hold the same values in the same order.
	rows, err := s.GetRows(dstTableName, "id, u, ip4, ip6")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2*len(variants))

	for i, row := range rows.Records {
		want := variants[i%len(variants)]
		require.Len(s.T(), row, 4)
		require.Equal(s.T(), want.u, fmt.Sprint(row[1].Value()), "uuid mismatch at row %d", i+1)
		require.Equal(s.T(), want.ip4, fmt.Sprint(row[2].Value()), "inet4 mismatch at row %d", i+1)
		require.Equal(s.T(), want.ip6, fmt.Sprint(row[3].Value()), "inet6 mismatch at row %d", i+1)
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_MariaTypes exercises the binlog ALTER TABLE ADD COLUMN path
// (processAlterTableQuery -> QkindFromMysqlColumnType) together with the row-metadata decode
// path for a broad spectrum of MySQL/MariaDB column types.
func (s MySQLClickHouseSuite) Test_MySQL_AlterTableAddColumnTypes() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	// ENUM/SET columns added during CDC need binlog row metadata to resolve their member names.
	cmp, err := mysource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("ALTER ADD COLUMN enum/set decoding requires binlog row metadata")
	}

	srcTableName := "test_add_col_types"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_add_col_types_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	cols := mysqlAddColumnTestCases(mysource.Config.Flavor)

	adds := make([]string, len(cols))
	names := make([]string, 0, len(cols)+1)
	vals := make([]string, len(cols))
	names = append(names, "id")
	for i, c := range cols {
		adds[i] = "ADD COLUMN " + c.name + " " + c.def
		names = append(names, c.name)
		vals[i] = c.val
	}

	// Single multi-column ALTER: processAlterTableQuery iterates every ADD COLUMN spec, so this
	// exercises the DDL parse for all types at once.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("ALTER TABLE %s %s", srcFullName, strings.Join(adds, ", "))))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (%s) VALUES (1, %s)", srcFullName, strings.Join(names, ", "), strings.Join(vals, ", "))))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc add column", srcTableName, dstTableName, strings.Join(names, ","))

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_AlterTableAddExcludedColumn() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	supportsBinlogRowMetadata, err := mysource.IsBinlogRowMetadataSupported(s.T().Context())
	require.NoError(s.T(), err)
	if !supportsBinlogRowMetadata {
		s.T().Skip("column exclusion requires binlog row metadata")
	}

	srcTableName := "test_add_excluded_col"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_add_excluded_col_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTableName),
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcFullName,
			DestinationTableIdentifier: dstTableName,
			Exclude:                    []string{"secret"},
			ShardingKey:                "id",
		}},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf("ALTER TABLE %s ADD COLUMN secret TEXT", srcFullName)))
	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id, secret) VALUES (1, 'do not replicate')", srcFullName)))

	e2e.EnvWaitForCount(env, s, "waiting on cdc add excluded column", dstTableName, "id", 1)

	rows, err := s.GetRows(dstTableName, "*")
	require.NoError(s.T(), err)
	for _, field := range rows.Schema.Fields {
		require.NotEqual(s.T(), "secret", field.Name, "excluded column added during CDC reached the destination schema")
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_AlterTableAddColumnDefault covers rows that existed before an ADD COLUMN with a
// DEFAULT.
func (s MySQLClickHouseSuite) Test_MySQL_AlterTableAddColumnDefault() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	type mysqlAddColumnDefaultCase struct{ name, def, val string }
	mysqlAddColumnDefaultTestCases := func(rowMetadata bool, time64 bool) []mysqlAddColumnDefaultCase {
		cols := []mysqlAddColumnDefaultCase{
			{"c_tinyint", "TINYINT DEFAULT -128", "-1"},
			{"c_tinyint_u", "TINYINT UNSIGNED DEFAULT 255", "1"},
			{"c_bool", "TINYINT(1) DEFAULT TRUE", "0"},
			{"c_smallint", "SMALLINT DEFAULT -32768", "3"},
			{"c_mediumint", "MEDIUMINT DEFAULT 8388607", "4"},
			{"c_int", "INT DEFAULT 5", "10"},
			{"c_int_neg", "INT DEFAULT -1", "-20"},
			{"c_int_zero", "INT DEFAULT 0", "1"},
			{"c_int_nn", "INT NOT NULL DEFAULT 7", "30"},
			{"c_int_u", "INT UNSIGNED DEFAULT 4294967295", "1"},
			{"c_bigint", "BIGINT DEFAULT -9223372036854775808", "1"},
			{"c_bigint_u", "BIGINT UNSIGNED DEFAULT 18446744073709551615", "1"},
			{"c_year", "YEAR DEFAULT 2021", "2022"},
			// Approximate and exact numeric; DECIMAL keeps the scale as written.
			{"c_float", "FLOAT DEFAULT 1.5", "2.5"},
			{"c_double", "DOUBLE DEFAULT 2.5", "3.5"},
			{"c_decimal", "DECIMAL(10,2) DEFAULT 1.50", "9.99"},
			{"c_decimal_big", "DECIMAL(60,3) DEFAULT 780780780.780", "1.000"},
			// Date and time literals.
			{"c_date", "DATE DEFAULT '2020-01-02'", "'2021-02-03'"},
			{"c_datetime", "DATETIME(3) DEFAULT '2020-01-02 03:04:05.678'", "'2021-02-03 04:05:06.789'"},
			// Strings, including the quoting edge cases and a charset-prefixed literal.
			{"c_char", "CHAR(10) DEFAULT 'abc'", "'xyz'"},
			{"c_varchar", "VARCHAR(20) DEFAULT 'dflt'", "'set'"},
			{"c_varchar_empty", "VARCHAR(20) DEFAULT ''", "'nonempty'"},
			{"c_varchar_quote", "VARCHAR(20) DEFAULT 'it''s'", "'x'"},
			{"c_varchar_charset", "VARCHAR(20) CHARACTER SET utf8mb4 DEFAULT 'uni'", "'y'"},
			// Binary types accept a plain DEFAULT where BLOB does not.
			{"c_binary", "BINARY(4) DEFAULT 'abcd'", "'wxyz'"},
			{"c_varbinary", "VARBINARY(10) DEFAULT 'bin'", "'other'"},
		}

		// Only a Time64 column holds the source literal; without it the destination keeps time as
		// an offset from the epoch, so the default is declined (see the untranslated test).
		if time64 {
			cols = append(cols, mysqlAddColumnDefaultCase{"c_time", "TIME DEFAULT '13:14:15'", "'16:17:18'"})
		}

		// Without row metadata these land as an ordinal/bitmask that the member name in the DDL
		// cannot fill, so the default is declined and there is nothing to assert.
		if rowMetadata {
			cols = append(cols,
				mysqlAddColumnDefaultCase{"c_enum", "ENUM('a','b','c') DEFAULT 'b'", "'c'"},
				mysqlAddColumnDefaultCase{"c_set", "SET('x','y','z') DEFAULT 'x,z'", "'y'"},
			)
		}

		return cols
	}

	srcTableName := "test_add_col_default"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_add_col_default_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id) VALUES (1)", srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Row 1 must land before the ALTER so it sits in a part predating the new columns; that is
	// what makes ClickHouse fall back to the column default when reading it.
	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id")

	supportsBinlogRowMetadata, err := mysource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
	require.NoError(s.T(), err)

	flags, err := s.DestinationConnector().(*connclickhouse.ClickHouseConnector).GetFlags(s.T().Context())
	require.NoError(s.T(), err)

	cols := mysqlAddColumnDefaultTestCases(supportsBinlogRowMetadata >= 0,
		slices.Contains(flags, shared.Flag_ClickHouseTime64Enabled))
	adds := make([]string, len(cols))
	names := make([]string, 0, len(cols)+1)
	vals := make([]string, len(cols))
	names = append(names, "id")
	for i, c := range cols {
		adds[i] = "ADD COLUMN " + c.name + " " + c.def
		names = append(names, c.name)
		vals[i] = c.val
	}

	// Row 3 is synced in the same batch as the ALTER but before it, so its raw data has no key for
	// the new columns while normalize already writes them; it has to fall back to their defaults.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id) VALUES (3)", srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("ALTER TABLE %s %s", srcFullName, strings.Join(adds, ", "))))

	// Row 2 arrives through CDC carrying its own values, so the ordinary path is exercised
	// alongside row 1's read-time default.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf("INSERT INTO %s (%s) VALUES (2, %s)",
		srcFullName, strings.Join(names, ", "), strings.Join(vals, ", "))))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc add column with default",
		srcTableName, dstTableName, strings.Join(names, ","))

	// Row 4 lands in a batch after the one that added the columns, where normalize no longer checks
	// for missing keys; the source defaults have to come through its raw data.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id) VALUES (4)", srcFullName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on batch after add column with default",
		srcTableName, dstTableName, strings.Join(names, ","))

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_AlterTableAddColumnDefaultUntranslated covers defaults deliberately not carried over,
// whether declined while reading the DDL or by the destination. Neither may stall replication for
// the table.
func (s MySQLClickHouseSuite) Test_MySQL_AlterTableAddColumnDefaultUntranslated() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_add_col_default_untranslated"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_add_col_default_untranslated_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	type mysqlAddColumnDefaultCase struct{ name, def, val string }
	cols := []mysqlAddColumnDefaultCase{
		// Evaluating this on the destination would yield a different value per query, so it is
		// declined rather than translated.
		{"c_now", "DATETIME DEFAULT CURRENT_TIMESTAMP", "'2021-02-03 04:05:06'"},
		// Nullable columns already read back as NULL, so nothing needs to be emitted.
		{"c_null", "INT DEFAULT NULL", "42"},
		// Bit literals are not rendered.
		{"c_bit", "BIT(8) DEFAULT b'101'", "b'11111111'"},
		// Backslashes escape differently across dialects, so the default is declined.
		{"c_backslash", `VARCHAR(10) DEFAULT 'a\\b'`, "'plain'"},
		// Declined unless the destination has Time64, since DateTime64 holds time as an offset
		// from the epoch rather than as the literal MySQL states.
		{"c_time", "TIME DEFAULT '13:14:15'", "'16:17:18'"},
	}

	adds := make([]string, len(cols))
	names := make([]string, 0, len(cols)+1)
	vals := make([]string, len(cols))
	names = append(names, "id")
	for i, c := range cols {
		adds[i] = "ADD COLUMN " + c.name + " " + c.def
		names = append(names, c.name)
		vals[i] = c.val
	}

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("ALTER TABLE %s %s", srcFullName, strings.Join(adds, ", "))))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf("INSERT INTO %s (%s) VALUES (1, %s)",
		srcFullName, strings.Join(names, ", "), strings.Join(vals, ", "))))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc add column with untranslated default",
		srcTableName, dstTableName, strings.Join(names, ","))

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Numbers() {
	if mysource, ok := s.Source().(*e2e.MySqlSource); !ok || mysource.Config.Flavor != protos.MySqlFlavor_MYSQL_MYSQL {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_float"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_float_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, num numeric, num603 numeric(60, 3), f32 float, f64 double precision, r real)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s(num,num603,f32,f64,r)VALUES(1.23,780780780.780,1.41421,2.718281828459045,6.28319)`,
			quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,num,num603,f32,f64,r")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO%s(num,num603,f32,f64,r)VALUES(1.23,780780780.780,1.41421,2.718281828459045,6.28319)`,
			quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id,num,num603,f32,f64,r")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Decimal_Over_38_Integer_Digits() {
	srcTableName := "test_decimal_wide"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_decimal_wide_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, d40 decimal(40, 0), d65 decimal(65, 20))`, quotedSrcFullName)))

	insertQuery := fmt.Sprintf(`INSERT INTO %s(d40,d65)VALUES
		(99999999999999999999999999999999999999,123456789012345678901234567890123456789.12345678901234567890),
		(100000000000000000000000000000000000000,-123456789012345678901234567890123456789.12345678901234567890),
		(-340282366920938463463374607431768211455,999999999999999999999999999999999999999999999.99999999999999999999)`,
		quotedSrcFullName)
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), insertQuery))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,d40,d65")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), insertQuery))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc insert", srcTableName, dstTableName, "id,d40,d65")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`UPDATE %s SET d40=340282366920938463463374607431768211455 WHERE id=1`, quotedSrcFullName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc update", srcTableName, dstTableName, "id,d40,d65")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Geometric_Types() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_mysql_geometric_types"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_mysql_geometric_types"

	// Create a table with a geometry column that can store any geometric type
	err := s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s(
			id serial PRIMARY KEY,
			geometry_col GEOMETRY
		)`, srcFullName))
	require.NoError(s.T(), err)

	// Insert test data with various geometric types
	err = s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		INSERT INTO %s (geometry_col) VALUES
			(ST_GeomFromText('POINT(1 2)')),
			(ST_GeomFromText('LINESTRING(1 2, 3 4)')),
			(ST_GeomFromText('POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))')),
			(ST_GeomFromText('MULTIPOINT(1 2, 3 4)')),
			(ST_GeomFromText('MULTILINESTRING((1 2, 3 4), (5 6, 7 8))')),
			(ST_GeomFromText('MULTIPOLYGON(((1 1, 3 1, 3 3, 1 3, 1 1)), ((4 4, 6 4, 6 6, 4 6, 4 4)))')),
			(ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 2), LINESTRING(1 2, 3 4))')),
			(ST_GeomFromText('POINT(5 6)', 3857))`, srcFullName))
	require.NoError(s.T(), err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, "clickhouse_test_mysql_geometric_types"),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Wait for initial snapshot to complete
	e2e.EnvWaitForCount(env, s, "waiting for initial snapshot count", dstTableName, "id", 8)

	// Insert additional rows to test CDC
	err = s.Source().Exec(s.T().Context(), fmt.Sprintf(`
	INSERT INTO %s (geometry_col) VALUES
		(ST_GeomFromText('POINT(10 20)')),
		(ST_GeomFromText('LINESTRING(10 20, 30 40)')),
		(ST_GeomFromText('POLYGON((10 10, 30 10, 30 30, 10 30, 10 10))')),
		(ST_GeomFromText('POINT(30 40)', 3857))`, srcFullName))
	require.NoError(s.T(), err)

	// Wait for CDC to replicate the new rows
	e2e.EnvWaitForCount(env, s, "waiting for CDC count", dstTableName, "id", 12)

	// Verify that the data was correctly replicated
	rows, err := s.GetRows(dstTableName, "id, geometry_col")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 12, "expected 12 rows")

	// Expected WKT format values for each geometric type.
	// SRID is intentionally dropped because ClickHouse doesn't support EWKT (SRID=N;WKT).
	expectedValues := []string{
		"POINT (1 2)",
		"LINESTRING (1 2, 3 4)",
		"POLYGON ((1 1, 3 1, 3 3, 1 3, 1 1))",
		"MULTIPOINT ((1 2), (3 4))",
		"MULTILINESTRING ((1 2, 3 4), (5 6, 7 8))",
		"MULTIPOLYGON (((1 1, 3 1, 3 3, 1 3, 1 1)), ((4 4, 6 4, 6 6, 4 6, 4 4)))",
		"GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (1 2, 3 4))",
		"POINT (5 6)",
		"POINT (10 20)",
		"LINESTRING (10 20, 30 40)",
		"POLYGON ((10 10, 30 10, 30 30, 10 30, 10 10))",
		"POINT (30 40)",
	}

	for i, row := range rows.Records {
		require.Len(s.T(), row, 2, "expected 2 columns")
		geometryVal := row[1].Value()
		require.Equal(s.T(), expectedValues[i], geometryVal, "geometry_col value mismatch at row %d", i+1)
	}

	// Clean up
	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Specific_Geometric_Types() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_mysql_s_geometric_types"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_mysql_s_geometric_types"

	// Create a table with a geometry column that can store any geometric type
	err := s.Source().Exec(s.T().Context(), fmt.Sprintf(`
	CREATE TABLE IF NOT EXISTS %s(
		id serial PRIMARY KEY,
		point_col POINT,
		linestring_col LINESTRING,
		polygon_col POLYGON,
		multipoint_col MULTIPOINT,
		multilinestring_col MULTILINESTRING,
		multipolygon_col MULTIPOLYGON,
		geometrycollection_col GEOMETRYCOLLECTION
	)`, srcFullName))
	require.NoError(s.T(), err)

	// Insert test data with various geometric types
	err = s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		INSERT INTO %s (
			point_col,
			linestring_col,
			polygon_col,
			multipoint_col,
			multilinestring_col,
			multipolygon_col,
			geometrycollection_col
		) VALUES (
			ST_GeomFromText('POINT(1 2)'),
			ST_GeomFromText('LINESTRING(1 2, 3 4)'),
			ST_GeomFromText('POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))'),
			ST_GeomFromText('MULTIPOINT(1 2, 3 4)'),
			ST_GeomFromText('MULTILINESTRING((1 2, 3 4), (5 6, 7 8))'),
			ST_GeomFromText('MULTIPOLYGON(((1 1, 3 1, 3 3, 1 3, 1 1)), ((4 4, 6 4, 6 6, 4 6, 4 4)))'),
			ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 2), LINESTRING(1 2, 3 4))')
		), (
			ST_GeomFromText('POINT(5 6)', 3857),
			ST_GeomFromText('LINESTRING(5 6, 7 8)', 3857),
			ST_GeomFromText('POLYGON((5 5, 7 5, 7 7, 5 7, 5 5))', 3857),
			ST_GeomFromText('MULTIPOINT(5 6, 7 8)', 3857),
			ST_GeomFromText('MULTILINESTRING((5 6, 7 8), (9 10, 11 12))', 3857),
			ST_GeomFromText('MULTIPOLYGON(((5 5, 7 5, 7 7, 5 7, 5 5)), ((8 8, 10 8, 10 10, 8 10, 8 8)))', 3857),
			ST_GeomFromText('GEOMETRYCOLLECTION(POINT(5 6), LINESTRING(5 6, 7 8))', 3857)
		)`, srcFullName))
	require.NoError(s.T(), err)

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, "clickhouse_test_mysql_geometric_types"),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}

	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Wait for initial snapshot to complete
	e2e.EnvWaitForCount(env, s, "waiting for initial snapshot count", dstTableName, "id", 2)

	// Insert additional rows to test CDC
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
	INSERT INTO %s (
		point_col,
		linestring_col,
		polygon_col,
		multipoint_col,
		multilinestring_col,
		multipolygon_col,
		geometrycollection_col
	) VALUES (
		ST_PointFromText('POINT(10 20)'),
		ST_LineFromText('LINESTRING(10 20, 30 40)'),
		ST_PolygonFromText('POLYGON((10 10, 30 10, 30 30, 10 30, 10 10))'),
		ST_MPointFromText('MULTIPOINT(10 20, 30 40)'),
		ST_MLineFromText('MULTILINESTRING((10 20, 30 40), (50 60, 70 80))'),
		ST_MPolyFromText('MULTIPOLYGON(((10 10, 30 10, 30 30, 10 30, 10 10)), ((40 40, 60 40, 60 60, 40 60, 40 40)))'),
		ST_GeomCollFromText('GEOMETRYCOLLECTION(POINT(10 20), LINESTRING(10 20, 30 40))')
	), (
		ST_GeomFromText('POINT(40 50)', 3857),
		ST_GeomFromText('LINESTRING(40 50, 60 70)', 3857),
		ST_GeomFromText('POLYGON((10 20, 30 20, 30 40, 10 40, 10 20))', 3857),
		ST_GeomFromText('MULTIPOINT(40 50, 60 70)', 3857),
		ST_GeomFromText('MULTILINESTRING((40 50, 60 70), (10 20, 30 40))', 3857),
		ST_GeomFromText('MULTIPOLYGON(((10 20, 30 20, 30 40, 10 40, 10 20)), ((50 60, 70 60, 70 80, 50 80, 50 60)))', 3857),
		ST_GeomFromText('GEOMETRYCOLLECTION(POINT(40 50), LINESTRING(40 50, 60 70))', 3857)
	)`, srcFullName)))

	// Wait for CDC to replicate the new rows
	e2e.EnvWaitForCount(env, s, "waiting for CDC count", dstTableName, "id", 4)

	// Verify that the data was correctly replicated
	rows, err := s.GetRows(dstTableName, `id, point_col, linestring_col, polygon_col, multipoint_col,
		multilinestring_col, multipolygon_col, geometrycollection_col`)
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 4, "expected 4 rows")

	// Expected WKT format values for each geometric type.
	// SRID is intentionally dropped because ClickHouse doesn't support EWKT (SRID=N;WKT).
	expectedValues := [][]string{
		{
			"POINT (1 2)",
			"LINESTRING (1 2, 3 4)",
			"POLYGON ((1 1, 3 1, 3 3, 1 3, 1 1))",
			"MULTIPOINT ((1 2), (3 4))",
			"MULTILINESTRING ((1 2, 3 4), (5 6, 7 8))",
			"MULTIPOLYGON (((1 1, 3 1, 3 3, 1 3, 1 1)), ((4 4, 6 4, 6 6, 4 6, 4 4)))",
			"GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (1 2, 3 4))",
		},
		{
			"POINT (5 6)",
			"LINESTRING (5 6, 7 8)",
			"POLYGON ((5 5, 7 5, 7 7, 5 7, 5 5))",
			"MULTIPOINT ((5 6), (7 8))",
			"MULTILINESTRING ((5 6, 7 8), (9 10, 11 12))",
			"MULTIPOLYGON (((5 5, 7 5, 7 7, 5 7, 5 5)), ((8 8, 10 8, 10 10, 8 10, 8 8)))",
			"GEOMETRYCOLLECTION (POINT (5 6), LINESTRING (5 6, 7 8))",
		},
		{
			"POINT (10 20)",
			"LINESTRING (10 20, 30 40)",
			"POLYGON ((10 10, 30 10, 30 30, 10 30, 10 10))",
			"MULTIPOINT ((10 20), (30 40))",
			"MULTILINESTRING ((10 20, 30 40), (50 60, 70 80))",
			"MULTIPOLYGON (((10 10, 30 10, 30 30, 10 30, 10 10)), ((40 40, 60 40, 60 60, 40 60, 40 40)))",
			"GEOMETRYCOLLECTION (POINT (10 20), LINESTRING (10 20, 30 40))",
		},
		{
			"POINT (40 50)",
			"LINESTRING (40 50, 60 70)",
			"POLYGON ((10 20, 30 20, 30 40, 10 40, 10 20))",
			"MULTIPOINT ((40 50), (60 70))",
			"MULTILINESTRING ((40 50, 60 70), (10 20, 30 40))",
			"MULTIPOLYGON (((10 20, 30 20, 30 40, 10 40, 10 20)), ((50 60, 70 60, 70 80, 50 80, 50 60)))",
			"GEOMETRYCOLLECTION (POINT (40 50), LINESTRING (40 50, 60 70))",
		},
	}

	for i, row := range rows.Records {
		require.Len(s.T(), row, 8, "expected 8 columns")
		for j := 1; j < 8; j++ {
			geometryVal := row[j].Value()
			require.Equal(s.T(), expectedValues[i][j-1], geometryVal, "geometry value mismatch at row %d column %d", i+1, j)
		}
	}

	// Clean up
	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Schema_Changes() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	t := s.T()
	destinationSchemaConnector, ok := s.DestinationConnector().(connectors.GetTableSchemaConnector)
	if !ok {
		t.Skip("skipping test because destination connector does not implement GetTableSchemaConnector")
	}

	srcTable := "test_mysql_schema_changes"
	dstTable := "test_mysql_schema_changes_dst"
	srcTableName := e2e.AttachSchema(s, srcTable)
	dstTableName := s.DestinationTable(dstTable)
	secondSrcTable := "test_mysql_schema_changes_second"
	secondDstTable := "test_mysql_schema_changes_second_dst"
	secondSrcTableName := e2e.AttachSchema(s, secondSrcTable)

	require.NoError(t, s.Source().Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			c1 BIGINT
		);
	`, srcTableName)))
	require.NoError(t, s.Source().Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY
		);
	`, secondSrcTableName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:   e2e.AddSuffix(s, srcTable),
		TableMappings: e2e.TableMappings(s, srcTable, dstTable, secondSrcTable, secondDstTable),
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	// wait for PeerFlowStatusQuery to finish setup
	// and then insert and mutate schema repeatedly.
	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s(c1) VALUES(1)`, srcTableName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "normalize reinsert", srcTable, dstTable, "id,c1")

	expectedTableSchema := e2e.ExpectedDestinationSchema(s, dstTable, []*protos.FieldDescription{
		{Name: e2e.ExpectedDestinationIdentifier(s, "id"), Type: string(types.QValueKindUInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "c1"), Type: string(types.QValueKindInt64), TypeModifier: -1},
	})
	output, err := destinationSchemaConnector.GetTableSchema(t.Context(), nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: dstTableName}})
	e2e.EnvNoError(t, env, err)
	e2e.EnvTrue(t, env, e2e.RequireEqualTableSchemas(t, expectedTableSchema, output[dstTableName]))

	// alter source table, add column addedColumn and insert another row.
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf("ALTER TABLE %s ADD COLUMN `addedColumn` BIGINT", srcTableName)))
	// so that the batch finishes, insert a row into the second source table.
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s VALUES(DEFAULT)`, secondSrcTableName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "normalize altered row", srcTable, dstTable, "id,c1,coalesce(`addedColumn`,0) `addedColumn`")
	expectedTableSchema = e2e.ExpectedDestinationSchema(s, dstTable, []*protos.FieldDescription{
		{Name: e2e.ExpectedDestinationIdentifier(s, "id"), Type: string(types.QValueKindUInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "c1"), Type: string(types.QValueKindInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "addedColumn"), Type: string(types.QValueKindInt64), TypeModifier: -1},
	})
	output, err = destinationSchemaConnector.GetTableSchema(t.Context(), nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: dstTableName}})
	e2e.EnvNoError(t, env, err)
	e2e.EnvTrue(t, env, e2e.RequireEqualTableSchemas(t, expectedTableSchema, output[dstTableName]))

	env.Cancel(t.Context())
	e2e.RequireEnvCanceled(t, env)
}

func (s MySQLClickHouseSuite) Test_MySQL_GhOst_Schema_Changes() {
	if mySource, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	} else {
		cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
		require.NoError(s.T(), err)
		if cmp < 0 {
			s.T().Skip("only applies to mysql versions with binlog_row_metadata support")
		}
	}

	t := s.T()
	destinationSchemaConnector, ok := s.DestinationConnector().(connectors.GetTableSchemaConnector)
	if !ok {
		t.Skip("skipping test because destination connector does not implement GetTableSchemaConnector")
	}

	fixedBinaryInsertHex := "FF000102030405060708090A0B0C"
	fixedBinaryWantHex := fixedBinaryInsertHex + "0000"
	varBinaryWantHex := "FE000102030405060708090A0B0C0D00"

	srcTable := "test_mysql_ghost_schema"
	dstTable := "test_mysql_ghost_schema_dst"
	srcTableName := e2e.AttachSchema(s, srcTable)
	dstTableName := s.DestinationTable(dstTable)

	// Ghost table names (like gh-ost creates)
	ghostTable := "_" + srcTable + "_gho"
	ghostTableName := e2e.AttachSchema(s, ghostTable)
	oldTable := "_" + srcTable + "_del"
	oldTableName := e2e.AttachSchema(s, oldTable)

	// Create initial table with id and c1
	require.NoError(t, s.Source().Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			c1 BIGINT
		)
	`, srcTableName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTable),
		TableNameMapping: map[string]string{e2e.AttachSchema(s, srcTable): dstTable},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	// Insert initial row
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s(c1) VALUES(1)`, srcTableName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "initial row", srcTable, dstTable, "id,c1")

	// Verify initial schema
	expectedTableSchema := e2e.ExpectedDestinationSchema(s, dstTable, []*protos.FieldDescription{
		{Name: e2e.ExpectedDestinationIdentifier(s, "id"), Type: string(types.QValueKindUInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "c1"), Type: string(types.QValueKindInt64), TypeModifier: -1},
	})
	output, err := destinationSchemaConnector.GetTableSchema(t.Context(), nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: dstTableName}})
	e2e.EnvNoError(t, env, err)
	e2e.EnvTrue(t, env, e2e.RequireEqualTableSchemas(t, expectedTableSchema, output[dstTableName]))

	// ============================================
	// Simulate gh-ost migration: add columns to test type detection
	// - c2: BIGINT (basic signed integer)
	// - c3: INT UNSIGNED (tests unsigned flag)
	// - c4: BLOB (tests binary charset -> QValueKindBytes)
	// - c5: TEXT (tests non-binary charset -> QValueKindString)
	// - c6: DECIMAL (no precision/scale -> typmod -1)
	// - c7: DECIMAL(10,2) (tests precision/scale extraction)
	// - c8: DECIMAL(18,6) (tests different precision/scale)
	// - c9: BINARY(16) (tests binary charset on STRING metadata type)
	// - c10: VARBINARY(16) (tests binary charset on VAR_STRING metadata type)
	// ============================================

	// 1. gh-ost creates ghost table with new schema (original + new columns)
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (
			id SERIAL PRIMARY KEY,
			c1 BIGINT,
			c2 BIGINT,
			c3 INT UNSIGNED,
			c4 BLOB,
			c5 TEXT,
			c6 DECIMAL,
			c7 DECIMAL(10,2),
			c8 DECIMAL(18,6),
			c9 BINARY(16),
			c10 VARBINARY(16)
		)
	`, ghostTableName)))

	// 2. gh-ost copies existing data to ghost table (we simulate this)
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		INSERT INTO %s (id, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10)
		SELECT id, c1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL FROM %s
	`, ghostTableName, srcTableName)))

	// 3. Insert another row into original table (gh-ost would capture this via binlog and apply to ghost)
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s(c1) VALUES(2)`, srcTableName)))
	// Simulate gh-ost applying it to ghost table
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO %s(c1, c2, c3, c4, c5, c6, c7, c8, c9, c10) VALUES(2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
		ghostTableName,
	)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "pre-cutover row", srcTable, dstTable, "id,c1")

	// 4. gh-ost atomic cut-over: rename both tables simultaneously
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		RENAME TABLE %s TO %s, %s TO %s
	`, srcTableName, oldTableName, ghostTableName, srcTableName)))

	// 5. Insert a row with the new columns populated (this goes to the new table, formerly ghost)
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO %s(c1, c2, c3, c4, c5, c6, c7, c8, c9, c10)
		VALUES(3, 300, 400, x'deadbeef', 'hello text', 123.45, 12345.67, 123456.789012, UNHEX('%s'), UNHEX('%s'))`,
		srcTableName, fixedBinaryInsertHex, varBinaryWantHex,
	)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "post-cutover row", srcTable, dstTable,
		"id,c1,coalesce(c2,0) c2,coalesce(c4,'') c4,coalesce(c5,'') c5,coalesce(c6,0) c6,coalesce(c7,0) c7,coalesce(c8,0) c8")

	// Verify c3 separately - MariaDB returns a different type here than MySQL and breaks coalesce
	dstRows, err := s.GetRows(dstTable, "id,c3")
	require.NoError(t, err)
	require.Len(t, dstRows.Records, 3)
	require.Equal(t, uint32(400), dstRows.Records[2][1].Value())

	dstRows, err = s.GetRows(dstTable, "id,c9,c10")
	require.NoError(t, err)
	require.Len(t, dstRows.Records, 3)

	qvalueBytes := func(qv types.QValue) []byte {
		switch v := qv.Value().(type) {
		case string:
			return []byte(v)
		case []byte:
			return v
		default:
			require.Failf(t, "unexpected binary column type", "type=%T value=%v", qv.Value(), qv.Value())
			return nil
		}
	}

	fixedBinaryWant, err := hex.DecodeString(fixedBinaryWantHex)
	require.NoError(t, err)
	varBinaryWant, err := hex.DecodeString(varBinaryWantHex)
	require.NoError(t, err)
	require.Equal(t, fixedBinaryWant, qvalueBytes(dstRows.Records[2][1]))
	require.Equal(t, varBinaryWant, qvalueBytes(dstRows.Records[2][2]))

	// Verify schema was updated to include the new columns.
	// BLOB/BINARY/VARBINARY are stored in ClickHouse as String,
	// our CH GetTableSchemaForTable always returns TypeModifier -1 for decimals
	expectedTableSchema = e2e.ExpectedDestinationSchema(s, dstTable, []*protos.FieldDescription{
		{Name: e2e.ExpectedDestinationIdentifier(s, "id"), Type: string(types.QValueKindUInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "c1"), Type: string(types.QValueKindInt64), TypeModifier: -1},
		{Name: e2e.ExpectedDestinationIdentifier(s, "c2"), Type: string(types.QValueKindInt64), TypeModifier: -1},  // BIGINT
		{Name: e2e.ExpectedDestinationIdentifier(s, "c3"), Type: string(types.QValueKindUInt32), TypeModifier: -1}, // INT UNSIGNED
		{Name: e2e.ExpectedDestinationIdentifier(s, "c4"), Type: string(types.QValueKindString), TypeModifier: -1}, // BLOB (binary charset)
		{
			Name: e2e.ExpectedDestinationIdentifier(s, "c5"), Type: string(types.QValueKindString),
			TypeModifier: -1,
		}, // TEXT (non-binary charset)
		{Name: e2e.ExpectedDestinationIdentifier(s, "c6"), Type: string(types.QValueKindNumeric), TypeModifier: -1}, // DECIMAL (default 10,0)
		{Name: e2e.ExpectedDestinationIdentifier(s, "c7"), Type: string(types.QValueKindNumeric), TypeModifier: -1}, // DECIMAL(10,2)
		{Name: e2e.ExpectedDestinationIdentifier(s, "c8"), Type: string(types.QValueKindNumeric), TypeModifier: -1}, // DECIMAL(18,6)
		{Name: e2e.ExpectedDestinationIdentifier(s, "c9"), Type: string(types.QValueKindString), TypeModifier: -1},  // BINARY(16)
		{Name: e2e.ExpectedDestinationIdentifier(s, "c10"), Type: string(types.QValueKindString), TypeModifier: -1}, // VARBINARY(16)
	})
	output, err = destinationSchemaConnector.GetTableSchema(t.Context(), nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: dstTableName}})
	e2e.EnvNoError(t, env, err)
	e2e.EnvTrue(t, env, e2e.RequireEqualTableSchemas(t, expectedTableSchema, output[dstTableName]))

	env.Cancel(t.Context())
	e2e.RequireEnvCanceled(t, env)
}

func (s MySQLClickHouseSuite) Test_MySQL_GhOst_AddColumnTypes() {
	mysource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	cmp, err := mysource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("gh-ost ADD COLUMN type detection requires binlog row metadata")
	}

	t := s.T()
	destinationSchemaConnector, ok := s.DestinationConnector().(connectors.GetTableSchemaConnector)
	if !ok {
		t.Skip("skipping schema assertion because destination connector does not implement GetTableSchemaConnector")
	}

	srcTable := "test_ghost_add_col_types"
	dstTable := "test_ghost_add_col_types_dst"
	srcTableName := e2e.AttachSchema(s, srcTable)
	dstTableName := s.DestinationTable(dstTable)

	ghostTable := "_" + srcTable + "_gho"
	ghostTableName := e2e.AttachSchema(s, ghostTable)
	oldTable := "_" + srcTable + "_del"
	oldTableName := e2e.AttachSchema(s, oldTable)

	require.NoError(t, s.Source().Exec(t.Context(),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", srcTableName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTable),
		TableNameMapping: map[string]string{e2e.AttachSchema(s, srcTable): dstTable},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)

	tc := e2e.NewTemporalClient(t)
	env := e2e.ExecutePeerflow(t, tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(t, env, flowConnConfig)

	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`INSERT INTO %s(id) VALUES(1)`, srcTableName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "initial row", srcTable, dstTable, "id")

	// Remove the pre-cutover row once CDC is confirmed working.
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`DELETE FROM %s WHERE id = 1`, srcTableName)))
	e2e.EnvWaitForEqualTablesWithNames(env, s, "row deleted", srcTable, dstTable, "id")

	cols := mysqlAddColumnTestCases(mysource.Config.Flavor)

	defs := make([]string, len(cols))
	names := make([]string, 0, len(cols)+1)
	// exclude c_bool: TINYINT(1) this type discrepancy is asserted explicitly later
	compareNames := make([]string, 0, len(cols)+1)
	vals := make([]string, len(cols))
	names = append(names, "id")
	compareNames = append(compareNames, "id")
	for i, c := range cols {
		defs[i] = c.name + " " + c.def
		names = append(names, c.name)
		if c.name != "c_bool" {
			compareNames = append(compareNames, c.name)
		}
		vals[i] = c.val
	}

	// 1. gh-ost creates ghost table with the original id column plus every new column, all
	// nullable so the pre-cutover backfill (step 2) can leave them unset.
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		CREATE TABLE %s (id INT PRIMARY KEY, %s)
	`, ghostTableName, strings.Join(defs, ", "))))

	// 2. gh-ost copies existing data to the ghost table (we simulate this).
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		INSERT INTO %s (id) SELECT id FROM %s
	`, ghostTableName, srcTableName)))

	// 3. gh-ost atomic cut-over: rename both tables simultaneously.
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(`
		RENAME TABLE %s TO %s, %s TO %s
	`, srcTableName, oldTableName, ghostTableName, srcTableName)))

	// 4. Insert a row with every new column populated (lands on the new table, formerly ghost).
	e2e.EnvNoError(t, env, s.Source().Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO %s (%s) VALUES (2, %s)`, srcTableName, strings.Join(names, ", "), strings.Join(vals, ", "),
	)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "post-cutover row", srcTable, dstTable, strings.Join(compareNames, ","))

	// TINYINT(1)/BOOL has no display width in TABLE_MAP_EVENT metadata, so it lands as a plain
	// signed TINYINT (Int8) rather than Boolean -- confirm that known discrepancy explicitly.
	output, err := destinationSchemaConnector.GetTableSchema(t.Context(), nil, shared.InternalVersion_Latest, protos.TypeSystem_Q,
		[]*protos.TableMapping{{SourceTableIdentifier: dstTableName}})
	e2e.EnvNoError(t, env, err)
	dstSchema := output[dstTableName]
	require.NotNil(t, dstSchema)
	boolColName := e2e.ExpectedDestinationIdentifier(s, "c_bool")
	foundBoolCol := false
	for _, col := range dstSchema.Columns {
		if col.Name == boolColName {
			foundBoolCol = true
			require.Equal(t, string(types.QValueKindInt8), col.Type,
				"TINYINT(1) added via the binlog-metadata-only path is expected to be Int8, not Boolean")
			break
		}
	}
	require.True(t, foundBoolCol, "expected column %s in destination schema", boolColName)

	env.Cancel(t.Context())
	e2e.RequireEnvCanceled(t, env)
}

func (s MySQLClickHouseSuite) Test_MySQL_NumToVarcharCoercion() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_coercion"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_coercion_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, num bigint, f32 float, f64 double precision)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s(num,f32,f64)VALUES(780780780,1.41421,2.718281828459045)`, quotedSrcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,num,f32,f64")

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		ALTER TABLE %s MODIFY COLUMN num VARCHAR(20), MODIFY COLUMN f32 VARCHAR(20), MODIFY COLUMN f64 VARCHAR(20)
	`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO%s(num,f32,f64)VALUES('780780780','1.41421','2.718281828459045')`, quotedSrcFullName)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id")

	var numCount, f32Count, f64Count uint64
	ch, err := connclickhouse.Connect(s.T().Context(), nil, s.Peer().GetClickhouseConfig())
	require.NoError(s.T(), err)
	require.NoError(s.T(), ch.QueryRow(
		s.T().Context(),
		"SELECT count(distinct num), count(distinct f32), count(distinct f64) FROM "+clickhouse.QuoteIdentifier(dstTableName),
	).Scan(&numCount, &f32Count, &f64Count))
	require.Equal(s.T(), uint64(1), numCount)
	require.Equal(s.T(), uint64(1), f32Count)
	require.Equal(s.T(), uint64(1), f64Count)

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_DateCoercion() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_date_coercion"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_date_coercion_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id SERIAL PRIMARY KEY,
			d_pre1970 DATE NOT NULL,
			d_post1970 DATE NOT NULL,
			d_zero DATE NOT NULL,
			d_zero_month DATE NOT NULL,
			d_zero_day DATE NOT NULL,
			d_dt3 DATE NOT NULL,
			d_dt6 DATE NOT NULL,
			d_ts DATE NOT NULL,
			d_ts3 DATE NOT NULL,
			d_ts6 DATE NOT NULL
		)`, quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (d_pre1970, d_post1970, d_zero, d_zero_month, d_zero_day, d_dt3, d_dt6, d_ts, d_ts3, d_ts6) VALUES
			('1926-02-02', '2025-02-02', '0000-00-00', '2000-00-01', '2000-01-00',
			'1926-02-02', '1926-02-02', '2025-02-02', '2025-02-02', '2025-02-02')`,
		quotedSrcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial",
		srcTableName, dstTableName, "id,d_pre1970,d_post1970,d_zero,d_zero_month,d_zero_day,d_dt3,d_dt6,d_ts,d_ts3,d_ts6")

	// NOTE: internally in MySQL these are DATETIME2 and TIMESTAMP2,
	// the older DATETIME and TIMESTAMP are pre-2013
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		ALTER TABLE %s
			MODIFY COLUMN d_pre1970 DATETIME NOT NULL,
			MODIFY COLUMN d_post1970 DATETIME NOT NULL,
			MODIFY COLUMN d_zero DATETIME NOT NULL,
			MODIFY COLUMN d_zero_month DATETIME NOT NULL,
			MODIFY COLUMN d_zero_day DATETIME NOT NULL,
			MODIFY COLUMN d_dt3 DATETIME(3) NOT NULL,
			MODIFY COLUMN d_dt6 DATETIME(6) NOT NULL,
			MODIFY COLUMN d_ts TIMESTAMP NOT NULL,
			MODIFY COLUMN d_ts3 TIMESTAMP(3) NOT NULL,
			MODIFY COLUMN d_ts6 TIMESTAMP(6) NOT NULL`,
		quotedSrcFullName)))

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (
			d_pre1970, d_post1970,
			d_zero, d_zero_month, d_zero_day,
			d_dt3, d_dt6,
			d_ts, d_ts3, d_ts6
		) VALUES (
		 	'1926-02-02 03:00:00', '2025-02-02 03:00:00',
			'0000-00-00 00:00:00', '2000-00-01 12:00:00', '2000-01-00 12:00:00',
			'1926-02-02 03:00:00.123', '1926-02-02 03:00:00.123456',
			'2025-02-02 03:00:00', '2025-02-02 03:00:00.654', '2025-02-02 03:00:00.654321'
		)`,
		quotedSrcFullName,
	)))

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on cdc", srcTableName, dstTableName, "id")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_DatetimeToDate_Error covers a column changed from DATETIME to DATE mid-CDC. Once the sync restarts,
// the column's type comes from the catalog, still timestamp, so a date-only value is an incompatible column type.
func (s MySQLClickHouseSuite) Test_MySQL_DatetimeToDate_Error() {
	if s.IsCluster() {
		s.T().Skip("source-side type change coverage does not need to run against ClickHouse cluster")
	}
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_datetime_to_date"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_datetime_to_date_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, d DATETIME NOT NULL)`, srcFullName,
	)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, d) VALUES (1, '2012-04-15 10:00:00')`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
	require.NoError(s.T(), err)

	e2e.EnvWaitForCount(env, s, "waiting on initial snapshot", dstTableName, "id,d", 1)
	// Seeing the snapshot row does not prove the CDC activity has started, so replicate one row first.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, d) VALUES (2, '2012-04-16 10:00:00')`, srcFullName,
	)))
	e2e.EnvWaitForCount(env, s, "waiting for CDC to replicate a row", dstTableName, "id,d", 2)

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`ALTER TABLE %s MODIFY COLUMN d DATE NOT NULL`, srcFullName,
	)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, d) VALUES (3, '2012-04-17')`, srcFullName,
	)))
	// Without column names in the binlog (no binlog_row_metadata, e.g. MySQL 5.7) the column name is unknown.
	errorLogged := func() bool {
		count, err := e2e.GetLogCount(s.T().Context(), catalogPool, flowConnConfig.FlowJobName, "error",
			"Incompatible type for column % in table %"+srcTableName)
		if err != nil {
			s.T().Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	}

	// Servers that send column names keep the new type in memory until the sync restarts, so the row syncs;
	// the others fail on it right away.
	failedBeforeRestart := false
	e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for the row after the type change or its error", func() bool {
		if errorLogged() {
			failedBeforeRestart = true
			return true
		}
		rows, err := s.GetRows(dstTableName, "id,d")
		return err == nil && len(rows.Records) == 3
	})

	if !failedBeforeRestart {
		e2e.SignalWorkflow(s.T().Context(), env, model.FlowSignal, model.PauseSignal)
		e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "pausing", func() bool {
			return env.GetFlowStatus(s.T()) == protos.FlowStatus_STATUS_PAUSED
		})
		e2e.SignalWorkflow(s.T().Context(), env, model.FlowSignal, model.NoopSignal)
		e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "resuming", func() bool {
			return env.GetFlowStatus(s.T()) == protos.FlowStatus_STATUS_RUNNING
		})
		require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
			`INSERT INTO %s (id, d) VALUES (4, '2012-04-18')`, srcFullName,
		)))
		e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for incompatible column type error", errorLogged)
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_DateTime_ClickHouse_Range verifies that MySQL DATE/DATETIME values outside
// ClickHouse's supported DateTime64/Date32 range ([1900, 2299]) are clamped to the nearest
// boundary.
func (s MySQLClickHouseSuite) Test_MySQL_DateTime_ClickHouse_Range() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTableName := "test_datetime_range"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	quotedSrcFullName := "\"" + strings.ReplaceAll(srcFullName, ".", "\".\"") + "\""
	dstTableName := "test_datetime_range_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY,
			d_null_low DATE NULL,
			d_null_high DATE NULL,
			d_nn_low DATE NOT NULL,
			d_nn_high DATE NOT NULL,
			d_ok DATE NOT NULL,
			dt_null_low DATETIME NULL,
			dt_null_high DATETIME NULL,
			dt_nn_low DATETIME NOT NULL,
			dt_nn_high DATETIME NOT NULL,
			dt_ok DATETIME NOT NULL
		)`, quotedSrcFullName)))

	// '1000-06-15' and '9999-06-15' are valid MySQL DATE/DATETIME values but fall outside
	// ClickHouse's [1900, 2299] range. The distinctive time-of-day (05:30:45) verifies that
	// clamping preserves the time-of-day, matching parseDateTime64BestEffortOrNull.
	insertRow := func(id int) error {
		return s.Source().Exec(s.T().Context(), fmt.Sprintf(`INSERT INTO %s (
			id,
			d_null_low, d_null_high, d_nn_low, d_nn_high, d_ok,
			dt_null_low, dt_null_high, dt_nn_low, dt_nn_high, dt_ok
		) VALUES (
			%d,
			'1000-06-15', '9999-06-15', '1000-06-15', '9999-06-15', '2000-01-02',
			'1000-06-15 05:30:45', '9999-06-15 05:30:45', '1000-06-15 05:30:45', '9999-06-15 05:30:45', '2000-01-02 03:04:05'
		)`, quotedSrcFullName, id))
	}

	require.NoError(s.T(), insertRow(1))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	// Enable nullable columns so nullable source columns map to Nullable(...) in ClickHouse,
	// verifying that clamping happens regardless of column nullability.
	flowConnConfig.Env = map[string]string{"PEERDB_NULLABLE": "true"}

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "id", 1)

	require.NoError(s.T(), insertRow(2))

	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "id", 2)

	colExprs := []string{"id"}
	for _, c := range []string{
		"d_null_low", "d_null_high", "d_nn_low", "d_nn_high", "d_ok",
		"dt_null_low", "dt_null_high", "dt_nn_low", "dt_nn_high", "dt_ok",
	} {
		colExprs = append(colExprs, fmt.Sprintf("ifNull(toString(%s),'')", c))
	}
	cols := strings.Join(colExprs, ",")
	rows, err := s.GetRows(dstTableName, cols)
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2, "expected snapshot + cdc rows")

	assertStr := func(qv types.QValue, expect string) {
		sv, ok := qv.Value().(string)
		require.Truef(s.T(), ok, "expected string, got %T", qv.Value())
		require.Equal(s.T(), expect, sv)
	}

	// Out-of-range values are clamped to the nearest ClickHouse boundary
	for _, row := range rows.Records {
		// DATE (Date32): clamps to the boundary day.
		assertStr(row[1], "1900-01-01") // d_null_low
		assertStr(row[2], "2299-12-31") // d_null_high
		assertStr(row[3], "1900-01-01") // d_nn_low
		assertStr(row[4], "2299-12-31") // d_nn_high
		assertStr(row[5], "2000-01-02") // d_ok
		// DATETIME (DateTime64(6)): clamps the date, preserves the time-of-day.
		assertStr(row[6], "1900-01-01 05:30:45.000000")  // dt_null_low
		assertStr(row[7], "2299-12-31 05:30:45.000000")  // dt_null_high
		assertStr(row[8], "1900-01-01 05:30:45.000000")  // dt_nn_low
		assertStr(row[9], "2299-12-31 05:30:45.000000")  // dt_nn_high
		assertStr(row[10], "2000-01-02 03:04:05.000000") // dt_ok
	}

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Column_Position_Shifting_DDL_Error() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForBinlogRowMetadata)
	require.NoError(s.T(), err)
	if cmp >= 0 {
		s.T().Skip("only applies to mysql versions WITHOUT binlog_row_metadata support")
	}

	testCases := []struct {
		name   string
		ddlSQL string
	}{
		{"drop_column", "DROP COLUMN c1"},
		{"add_column_after", "ADD COLUMN new_col INT AFTER id"},
		{"modify_column_first", "MODIFY COLUMN c1 INT FIRST"},
		{"change_column_after", "CHANGE COLUMN c1 c1_new INT AFTER id"},
	}

	for _, tc := range testCases {
		s.T().Run(tc.name, func(t *testing.T) {
			srcTableName := "test_position_shift_" + tc.name
			srcFullName := e2e.AttachSchema(s, srcTableName)
			dstTableName := fmt.Sprintf("test_position_shift_%s_dst", tc.name)

			require.NoError(t, s.Source().Exec(s.T().Context(), fmt.Sprintf(
				`CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, c1 INT)`, srcFullName,
			)))

			require.NoError(t, s.Source().Exec(s.T().Context(), fmt.Sprintf(
				`INSERT INTO %s (c1) VALUES (1)`, srcFullName,
			)))

			connectionGen := e2e.FlowConnectionGenerationConfig{
				FlowJobName:      e2e.AddSuffix(s, srcTableName),
				TableNameMapping: map[string]string{srcFullName: dstTableName},
				Destination:      s.Peer().Name,
			}
			flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
			flowConnConfig.DoInitialSnapshot = true

			temporalClient := e2e.NewTemporalClient(s.T())
			env := e2e.ExecutePeerflow(s.T(), temporalClient, flowConnConfig)
			e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)
			e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTableName, dstTableName, "id,c1")

			// Execute position-shifting DDL - this should cause an error
			require.NoError(t, s.Source().Exec(s.T().Context(), fmt.Sprintf(
				`ALTER TABLE %s %s`, srcFullName, tc.ddlSQL,
			)))

			catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
			require.NoError(t, err)
			e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for error message", func() bool {
				rows, err := catalogPool.Query(s.T().Context(), `
					SELECT COUNT(*) FROM peerdb_stats.flow_errors
					WHERE error_type='error'
					AND flow_name = $1
					AND error_message ILIKE '%Detected position-shifting DDL on table %'
				`, flowConnConfig.FlowJobName)
				if err != nil {
					t.Log("Error querying flow_errors:", err)
					return false
				}
				defer rows.Close()

				if rows.Next() {
					var count int64
					if err := rows.Scan(&count); err != nil {
						t.Log("Error scanning count:", err)
						return false
					}
					return count > 0
				}
				return false
			})

			env.Cancel(s.T().Context())
			e2e.RequireEnvCanceled(s.T(), env)
		})
	}
}

// Test_MySQL_BinlogIncident verifies that a MySQL binlog INCIDENT_EVENT (LOST_EVENTS) surfaces as
// a resync-required error on the mirror. It runs its own throwaway debug-build MySQL because the
// incident must be injected via the DBUG facility and requires a custom image.
func (s MySQLClickHouseSuite) Test_MySQL_BinlogIncident() {
	if s.IsCluster() {
		s.T().Skip("source-side incident coverage does not need to run against ClickHouse cluster")
	}
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("binlog incident injection requires a MySQL debug build; not available for MariaDB")
	}

	src, suffix := e2e.SetupMySQLTestContainerSource(s.T(), "mydbginc", e2e.MySQLTestContainerConfig{
		Image:                "ghcr.io/peerdb-io/mysql-debug:8.0.46",
		Flavor:               protos.MySqlFlavor_MYSQL_MYSQL,
		ReplicationMechanism: mySource.Config.ReplicationMechanism,
	})

	srcTableName := "incident"
	srcFullName := fmt.Sprintf("e2e_test_%s.%s", suffix, srcTableName)
	dstTableName := "incident_dst"

	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, val TEXT)`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: "test_mysql_binlog_incident_" + suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcFullName,
			DestinationTableIdentifier: dstTableName,
			ShardingKey:                "id",
		}},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	// The suite source is the shared CI MySQL; point the mirror at our debug source instead.
	flowConnConfig.SourceName = src.GeneratePeer(s.T()).Name

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// Inject a binlog incident (LOST_EVENTS). The DBUG symbol takes effect for the session that
	// runs the committing statement, so the SET and the INSERT must share a connection - the
	// connector reuses a single connection, so sequential Exec calls satisfy this.
	require.NoError(s.T(), src.Exec(s.T().Context(), "SET SESSION debug='+d,binlog_inject_incident'"))
	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, val) VALUES (1, 'incident')`, srcFullName,
	)))
	require.NoError(s.T(), src.Exec(s.T().Context(), "SET SESSION debug='-d,binlog_inject_incident'"))

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
	require.NoError(s.T(), err)
	e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for binlog incident error", func() bool {
		count, err := e2e.GetLogCount(s.T().Context(), catalogPool, flowConnConfig.FlowJobName, "error", "binlog incident event received")
		if err != nil {
			s.T().Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	})

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MariaDB_PartialRowEvent verifies how the mirror handles a MariaDB PARTIAL_ROW_DATA_EVENT
// (MariaDB 12.3+) - an oversized rows event fragmented across multiple binlog events.
func (s MySQLClickHouseSuite) Test_MariaDB_PartialRowEvent() {
	if s.IsCluster() {
		s.T().Skip("source-side partial row event coverage does not need to run against ClickHouse cluster")
	}
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MYSQL {
		s.T().Skip("only applies to maria flavor")
	}

	// binlog_row_event_fragment_threshold is pinned to its 1024-byte minimum so a modest row
	// overflows a single rows event and MariaDB splits it into PARTIAL_ROW_DATA_EVENT fragments.
	src, suffix := e2e.SetupMySQLTestContainerSource(s.T(), "mdbpart", e2e.MySQLTestContainerConfig{
		Image:                "mariadb:12.3",
		Flavor:               protos.MySqlFlavor_MYSQL_MARIA,
		ReplicationMechanism: protos.MySqlReplicationMechanism_MYSQL_GTID,
		ExtraServerFlags: []string{
			"--binlog-row-metadata=FULL",
			"--binlog-row-event-fragment-threshold=1024",
		},
	})

	srcTableName := "partial_rows"
	srcFullName := fmt.Sprintf("e2e_test_%s.%s", suffix, srcTableName)
	dstTableName := "partial_rows_dst"

	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, payload LONGTEXT)`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: "test_mariadb_partial_row_" + suffix,
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcFullName,
			DestinationTableIdentifier: dstTableName,
			ShardingKey:                "id",
		}},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	// The suite source is the shared CI MySQL; point the mirror at our MariaDB source instead.
	flowConnConfig.SourceName = src.GeneratePeer(s.T()).Name

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	catalogPool, err := internal.GetCatalogConnectionPoolFromEnv(s.T().Context())
	require.NoError(s.T(), err)

	// A fragmented rows event on a table OUTSIDE the pipe must NOT fail the mirror
	ignoredFullName := fmt.Sprintf("e2e_test_%s.partial_rows_ignored", suffix)
	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, payload LONGTEXT)`, ignoredFullName,
	)))
	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, payload) VALUES (1, REPEAT('y', 8192))`, ignoredFullName,
	)))
	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, payload) VALUES (1, 'small')`, srcFullName,
	)))
	e2e.EnvWaitForCount(env, s, "waiting for in-pipe row past out-of-pipe partial row event",
		dstTableName, "id,payload", 1)

	// An oversized row larger than the 1024-byte fragment threshold on the mirrored table itself is
	// fragmented into PARTIAL_ROW_DATA_EVENTs, which we don't reassemble and must fail loudly on.
	require.NoError(s.T(), src.Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, payload) VALUES (2, REPEAT('x', 8192))`, srcFullName,
	)))
	e2e.EnvWaitFor(s.T(), env, 3*time.Minute, "waiting for partial row event error", func() bool {
		count, err := e2e.GetLogCount(s.T().Context(), catalogPool, flowConnConfig.FlowJobName, "error", "fragmented oversized row events")
		if err != nil {
			s.T().Log("Error querying flow_errors:", err)
			return false
		}
		return count > 0
	})

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Default_Partition_Key_Parallel_Snapshot() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTable := "test_default_partition_key_parallel"
	srcFullName := e2e.AttachSchema(s, srcTable)
	dstTable := "test_default_partition_key_parallel_dst"

	const numRows = 100
	const numPartitions = 8
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE %s (id BIGINT PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)", srcFullName)))
	for i := 1; i <= numRows; i++ {
		require.NoError(s.T(), s.Source().Exec(s.T().Context(),
			fmt.Sprintf("INSERT INTO %s (id) VALUES (%d)", srcFullName, i)))
	}

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, "default_partition_key_parallel"),
		// PartitionKey is not specified to test default partition key detection
		TableMappings: e2e.TableMappings(s, srcTable, dstTable),
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.SnapshotMaxParallelWorkers = 4
	flowConnConfig.SnapshotNumPartitionsOverride = numPartitions

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTable, dstTable, "id,created_at")

	partitionRows, err := s.Catalog().Query(s.T().Context(),
		`SELECT rows_in_partition FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name = $1`,
		flowConnConfig.FlowJobName)
	require.NoError(s.T(), err)
	defer partitionRows.Close()

	var partitionCount int32
	var totalRows int64
	for partitionRows.Next() {
		var rowsInPartition int64
		require.NoError(s.T(), partitionRows.Scan(&rowsInPartition))
		totalRows += rowsInPartition
		partitionCount++
	}
	require.NoError(s.T(), partitionRows.Err())
	require.EqualValues(s.T(), numPartitions, partitionCount)
	require.EqualValues(s.T(), numRows, totalRows)

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_String_Partition_Key_UUID_Parallel_Snapshot() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTable := "test_string_pk_uuid"
	srcFullName := e2e.AttachSchema(s, srcTable)
	dstTable := "test_string_pk_uuid_dst"

	const numRows = 100
	const numPartitions = 8
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE %s (id CHAR(36) PRIMARY KEY, val INT NOT NULL)", srcFullName)))
	for i := 1; i <= numRows; i++ {
		require.NoError(s.T(), s.Source().Exec(s.T().Context(),
			fmt.Sprintf("INSERT INTO %s (id, val) VALUES ('%s', %d)", srcFullName, uuid.NewString(), i)))
	}

	tableMappings := e2e.TableMappings(s, srcTable, dstTable)
	// a String column can't be used directly as a Distributed sharding key (ClickHouse
	// requires an integer-typed sharding expression), so hash it for the cluster suite
	for _, tm := range tableMappings {
		tm.ShardingKey = "cityHash64(id)"
	}
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, "string_pk_uuid"),
		// PartitionKey is not specified to test default partition key detection
		TableMappings: tableMappings,
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.SnapshotMaxParallelWorkers = 4
	flowConnConfig.SnapshotNumPartitionsOverride = numPartitions

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTable, dstTable, "id,val")

	partitionRows, err := s.Catalog().Query(s.T().Context(),
		`SELECT rows_in_partition FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name = $1`,
		flowConnConfig.FlowJobName)
	require.NoError(s.T(), err)
	defer partitionRows.Close()

	var partitionCount int32
	var totalRows int64
	for partitionRows.Next() {
		var rowsInPartition int64
		require.NoError(s.T(), partitionRows.Scan(&rowsInPartition))
		totalRows += rowsInPartition
		partitionCount++
	}
	require.NoError(s.T(), partitionRows.Err())
	require.EqualValues(s.T(), numPartitions, partitionCount)
	require.EqualValues(s.T(), numRows, totalRows)

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_String_Partition_Key_Arbitrary_Parallel_Snapshot() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTable := "test_string_pk_non_uuid"
	srcFullName := e2e.AttachSchema(s, srcTable)
	dstTable := "test_string_pk_non_uuid_dst"

	const numRows = 100
	const numPartitions = 10
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE %s (id VARCHAR(50) PRIMARY KEY, val INT NOT NULL)", srcFullName)))
	seen := make(map[string]struct{}, numRows)
	values := make([]string, 0, numRows)
	for len(seen) < numRows {
		keyBytes := make([]byte, 10)
		for i := range keyBytes {
			keyBytes[i] = byte('a' + rand.IntN(26)) //nolint:gosec // test data
		}
		key := string(keyBytes)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		values = append(values, fmt.Sprintf("('%s', %d)", key, rand.IntN(100))) //nolint:gosec // test data
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id, val) VALUES %s", srcFullName, strings.Join(values, ","))))

	// to make stats more accurate on a freshly generated table
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), "ANALYZE TABLE "+srcFullName))

	tableMappings := e2e.TableMappings(s, srcTable, dstTable)
	// a String column can't be used directly as a Distributed sharding key (ClickHouse
	// requires an integer-typed sharding expression), so hash it for the cluster suite
	for _, tm := range tableMappings {
		tm.ShardingKey = "cityHash64(id)"
	}
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, "string_pk_non_uuid"),
		// PartitionKey is not specified to test default partition key detection
		TableMappings: tableMappings,
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.SnapshotMaxParallelWorkers = 4
	flowConnConfig.SnapshotNumPartitionsOverride = numPartitions

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTable, dstTable, "id,val")

	partitionRows, err := s.Catalog().Query(s.T().Context(),
		`SELECT rows_in_partition FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name = $1`,
		flowConnConfig.FlowJobName)
	require.NoError(s.T(), err)
	defer partitionRows.Close()

	var partitionCount int32
	var totalRows int64
	for partitionRows.Next() {
		var rowsInPartition int64
		require.NoError(s.T(), partitionRows.Scan(&rowsInPartition))
		totalRows += rowsInPartition
		partitionCount++
	}
	require.NoError(s.T(), partitionRows.Err())
	require.EqualValues(s.T(), numPartitions, partitionCount)
	require.EqualValues(s.T(), numRows, totalRows)

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_Generated_Column_Escapes_Parallel_Snapshot snapshots a generated column containing a quote.
func (s MySQLClickHouseSuite) Test_MySQL_Generated_Column_Escapes_Parallel_Snapshot() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTable := "test_gcol_escapes"
	srcFullName := e2e.AttachSchema(s, srcTable)
	dstTable := "test_gcol_escapes_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`CREATE TABLE %s (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL,
			name_quote VARCHAR(200) AS (concat(lower(name), '\'s')))`,
		srcFullName)))
	// hex literals keep the inserted values independent of escaping
	names := []string{`O'Brien`, `C:\tmp\x`, `plain`, `a\'b`}
	values := make([]string, len(names))
	for i, name := range names {
		values[i] = fmt.Sprintf("(%d, X'%s')", i+1, hex.EncodeToString([]byte(name)))
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id, name) VALUES %s", srcFullName, strings.Join(values, ","))))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:   e2e.AddSuffix(s, "gcol_escapes"),
		TableMappings: e2e.TableMappings(s, srcTable, dstTable),
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	// more than one partition so the min/max partitioning query runs against the table
	flowConnConfig.SnapshotNumPartitionsOverride = 2

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTable, dstTable, "id,name,name_quote")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

// Test_MySQL_String_Partition_Key_Special_Chars_Parallel_Snapshot checks that a max key containing a backslash
// is not dropped. If the boundary literal is escaped for the wrong sql_mode, `key_99\max` is read back as
// `key_99\\max`, which sorts below the real max, so the last partition silently misses that row.
func (s MySQLClickHouseSuite) Test_MySQL_String_Partition_Key_Special_Chars_Parallel_Snapshot() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	srcTable := "test_string_pk_special_chars"
	srcFullName := e2e.AttachSchema(s, srcTable)
	dstTable := "test_string_pk_special_chars_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("CREATE TABLE %s (id VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY, val INT NOT NULL)",
			srcFullName)))

	const numRows = 50
	const numPartitions = 8
	keys := make([]string, numRows)
	for i := range numRows - 1 {
		keys[i] = fmt.Sprintf("key_%02d", i)
	}
	// a raw string, so this is one literal backslash (0x5C); under binary collation the wrongly escaped form sorts first:
	// key_99\max bytes:  6B 65 79 5F 39 39 5C 6D 61 78
	// key_99\\max bytes: 6B 65 79 5F 39 39 5C 5C 6D 61 78
	keys[numRows-1] = `key_99\max`

	// insert via hex literals so the insert itself is independent of escaping
	values := make([]string, len(keys))
	for i, key := range keys {
		values[i] = fmt.Sprintf("(X'%s', %d)", hex.EncodeToString([]byte(key)), i)
	}
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf("INSERT INTO %s (id, val) VALUES %s", srcFullName, strings.Join(values, ","))))

	// to make stats more accurate on a freshly generated table
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), "ANALYZE TABLE "+srcFullName))

	tableMappings := e2e.TableMappings(s, srcTable, dstTable)
	for _, tm := range tableMappings {
		tm.ShardingKey = "cityHash64(id)"
	}
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:   e2e.AddSuffix(s, "string_pk_special_chars"),
		TableMappings: tableMappings,
		Destination:   s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true
	flowConnConfig.SnapshotMaxParallelWorkers = 4
	flowConnConfig.SnapshotNumPartitionsOverride = numPartitions

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForEqualTablesWithNames(env, s, "waiting on initial", srcTable, dstTable, "id,val")

	partitionRows, err := s.Catalog().Query(s.T().Context(),
		`SELECT rows_in_partition FROM peerdb_stats.qrep_partitions WHERE parent_mirror_name = $1`,
		flowConnConfig.FlowJobName)
	require.NoError(s.T(), err)
	defer partitionRows.Close()

	var totalRows int64
	for partitionRows.Next() {
		var rowsInPartition int64
		require.NoError(s.T(), partitionRows.Scan(&rowsInPartition))
		totalRows += rowsInPartition
	}
	require.NoError(s.T(), partitionRows.Err())
	require.EqualValues(s.T(), numRows, totalRows)

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_NoPrimaryKey_CDC() {
	if _, ok := s.Source().(*e2e.MySqlSource); !ok {
		s.T().Skip("only applies to mysql")
	}

	var shardingKey string
	if s.IsCluster() {
		shardingKey = "rand()"
	}

	srcTableName := "test_no_pkey_cdc"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_no_pkey_cdc"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id INT, val TEXT)`, srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s VALUES (1, 'a'), (2, 'b')`, srcFullName)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, "mysql_no_pkey_cdc"),
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcFullName,
			DestinationTableIdentifier: dstTableName,
			Engine:                     protos.TableEngine_CH_ENGINE_MERGE_TREE,
			// rand() is required for cluster mode: Distributed tables with multiple shards
			// need a sharding expression. No natural key exists on a PK-less table.
			ShardingKey: shardingKey,
		}},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	// waitForNonDeletedCount polls CH without FINAL (MergeTree rejects FINAL).
	waitForNonDeletedCount := func(expected int, reason string) {
		s.T().Helper()
		e2e.EnvWaitFor(s.T(), env, 3*time.Minute, reason, func() bool {
			s.T().Helper()
			n, err := s.CountNonDeletedRows(dstTableName)
			if err != nil {
				s.T().Log(err)
				return false
			}
			return n == expected
		})
	}

	// Snapshot: 2 rows expected in CH.
	waitForNonDeletedCount(2, "waiting on snapshot")

	// CDC INSERT: 3 rows in CH.
	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s VALUES (3, 'c')`, srcFullName)))
	waitForNonDeletedCount(3, "waiting on cdc insert")

	// CDC UPDATE: MergeTree appends the updated row without removing the original.
	// Source has 3 rows; CH now has 4 non-deleted rows (row-1-original, row-1-updated, row-2, row-3).
	// The count growing from 3→4 documents the append-only semantics: no dedup without an ordering key.
	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`UPDATE %s SET val='updated' WHERE id=1`, srcFullName)))
	waitForNonDeletedCount(4, "waiting on cdc update")

	// CDC DELETE + subsequent INSERT: the DELETE must not crash the pipeline. A delete-marker row
	// (is_deleted=1) is appended to CH but the original row-2 (is_deleted=0) stays visible.
	// The following INSERT (id=4) arriving at count=5 confirms the pipeline survived the DELETE.
	// count=5: row1_orig, row1_updated, row2_orig (is_deleted=0 retained), row3, row4
	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`DELETE FROM %s WHERE id=2`, srcFullName)))
	e2e.EnvNoError(s.T(), env, s.Source().Exec(s.T().Context(),
		fmt.Sprintf(`INSERT INTO %s VALUES (4, 'd')`, srcFullName)))
	waitForNonDeletedCount(5, "waiting on cdc after delete")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_Invisible_Column_Consistency() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}

	minVersion := mysql_validation.MySQLMinVersionForInvisibleColumns
	if mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MARIA {
		minVersion = mysql_validation.MariaDBMinVersionForInvisibleColumns
	}
	cmp, err := mySource.CompareServerVersion(s.T().Context(), minVersion)
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("server version does not support invisible columns")
	}

	srcTableName := "test_my_invisible"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_my_invisible_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id INT PRIMARY KEY,
			name VARCHAR(50) NOT NULL,
			secret INT NOT NULL DEFAULT 0 INVISIBLE
		)
	`, srcFullName)))

	// Pre-snapshot row with an explicit, non-default invisible value.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name, secret) VALUES (1, 'snap', 111)`, srcFullName,
	)))

	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName:      e2e.AddSuffix(s, srcTableName),
		TableNameMapping: map[string]string{srcFullName: dstTableName},
		Destination:      s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "id,name,secret", 1)

	// Post-snapshot CDC row with a distinct invisible value.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (id, name, secret) VALUES (2, 'cdc', 222)`, srcFullName,
	)))

	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "id,name,secret", 2)

	rows, err := s.GetRows(dstTableName, "id,name,secret")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2)
	// Snapshot row must carry the real invisible value, not the destination default.
	require.EqualValues(s.T(), 111, rows.Records[0][2].Value(), "snapshot invisible column should be pulled")
	require.EqualValues(s.T(), 222, rows.Records[1][2].Value(), "cdc invisible column should be pulled")

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}

func (s MySQLClickHouseSuite) Test_MySQL_GIPK_Consistency() {
	mySource, ok := s.Source().(*e2e.MySqlSource)
	if !ok {
		s.T().Skip("only applies to mysql")
	}
	if mySource.Config.Flavor == protos.MySqlFlavor_MYSQL_MARIA {
		s.T().Skip("GIPK is not supported by MariaDB")
	}
	cmp, err := mySource.CompareServerVersion(s.T().Context(), mysql_validation.MySQLMinVersionForGeneratedInvisiblePrimaryKey)
	require.NoError(s.T(), err)
	if cmp < 0 {
		s.T().Skip("server version does not support generated invisible primary key")
	}

	srcTableName := "test_my_gipk"
	srcFullName := e2e.AttachSchema(s, srcTableName)
	dstTableName := "test_my_gipk_dst"

	require.NoError(s.T(), s.Source().Exec(s.T().Context(), `SET SESSION sql_generate_invisible_primary_key = ON`))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			name VARCHAR(50) NOT NULL
		)
	`, srcFullName)))
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), `SET SESSION sql_generate_invisible_primary_key = OFF`))

	// Pre-snapshot row: my_row_id auto-assigns 1.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (name) VALUES ('snap')`, srcFullName,
	)))

	// The default TableNameMapping path shards on "id", which this table lacks
	// (its only key is the invisible my_row_id), so shard on the GIPK for the cluster suite.
	var shardingKey string
	if s.IsCluster() {
		shardingKey = "my_row_id"
	}
	connectionGen := e2e.FlowConnectionGenerationConfig{
		FlowJobName: e2e.AddSuffix(s, srcTableName),
		TableMappings: []*protos.TableMapping{{
			SourceTableIdentifier:      srcFullName,
			DestinationTableIdentifier: dstTableName,
			ShardingKey:                shardingKey,
		}},
		Destination: s.Peer().Name,
	}
	flowConnConfig := connectionGen.GenerateFlowConnectionConfigs(s)
	flowConnConfig.DoInitialSnapshot = true

	tc := e2e.NewTemporalClient(s.T())
	env := e2e.ExecutePeerflow(s.T(), tc, flowConnConfig)
	e2e.SetupCDCFlowStatusQuery(s.T(), env, flowConnConfig)

	e2e.EnvWaitForCount(env, s, "waiting on snapshot", dstTableName, "my_row_id,name", 1)

	// Post-snapshot CDC row: my_row_id auto-assigns 2.
	require.NoError(s.T(), s.Source().Exec(s.T().Context(), fmt.Sprintf(
		`INSERT INTO %s (name) VALUES ('cdc')`, srcFullName,
	)))

	e2e.EnvWaitForCount(env, s, "waiting on cdc", dstTableName, "my_row_id,name", 2)

	rows, err := s.GetRows(dstTableName, "my_row_id,name")
	require.NoError(s.T(), err)
	require.Len(s.T(), rows.Records, 2)
	// The snapshot row's my_row_id must be the real key value, not the destination default.
	require.EqualValues(s.T(), 1, rows.Records[0][0].Value(), "snapshot GIPK should be pulled")
	require.Equal(s.T(), "snap", rows.Records[0][1].Value())
	require.EqualValues(s.T(), 2, rows.Records[1][0].Value(), "cdc GIPK should be pulled")
	require.Equal(s.T(), "cdc", rows.Records[1][1].Value())

	env.Cancel(s.T().Context())
	e2e.RequireEnvCanceled(s.T(), env)
}
