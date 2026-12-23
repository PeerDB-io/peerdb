package connmysql

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/otel_metrics"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/datatypes"
	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestCheckTableMapForCompressedColumns(t *testing.T) {
	// id (normal), b (blob compressed, 140), v (varchar compressed, 141)
	ev := &replication.TableMapEvent{
		Schema:     []byte("db"),
		Table:      []byte("t"),
		ColumnType: []byte{0x03 /* MYSQL_TYPE_LONG */, mysqlColumnTypeVarcharCompressed, mysqlColumnTypeBlobCompressed},
		ColumnName: [][]byte{[]byte("id"), []byte("v"), []byte("b")},
	}

	t.Run("reports all compressed columns regardless of exclusion", func(t *testing.T) {
		err := checkTableMapForCompressedColumns(ev)
		require.ErrorContains(t, err, "COMPRESSED")
		var ccErr *exceptions.MySQLUnsupportedCompressedColumnError
		require.ErrorAs(t, err, &ccErr)
		require.Equal(t, []string{"v", "b"}, ccErr.Columns)
	})

	t.Run("no compressed columns yields no error", func(t *testing.T) {
		normal := &replication.TableMapEvent{ColumnType: []byte{0x03}}
		require.NoError(t, checkTableMapForCompressedColumns(normal))
	})

	t.Run("without column names the column is reported positionally", func(t *testing.T) {
		noMeta := &replication.TableMapEvent{
			Schema:     []byte("db"),
			Table:      []byte("t"),
			ColumnType: []byte{mysqlColumnTypeVarcharCompressed},
		}
		err := checkTableMapForCompressedColumns(noMeta)
		require.ErrorContains(t, err, "column #0")
	})
}

func TestParseSQLParsesTrailingNull(t *testing.T) {
	for _, tc := range []struct {
		name   string
		query  []byte
		assert func(*testing.T, ast.StmtNode)
	}{
		{
			name:  "alter table",
			query: []byte("ALTER TABLE t ADD COLUMN c INT\x00"),
			assert: func(t *testing.T, stmt ast.StmtNode) {
				t.Helper()
				require.IsType(t, &ast.AlterTableStmt{}, stmt)
			},
		},
		{
			name:  "commit",
			query: []byte("COMMIT\x00"),
			assert: func(t *testing.T, stmt ast.StmtNode) {
				t.Helper()
				require.IsType(t, &ast.CommitStmt{}, stmt)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mysqlParser := parser.New()
			_, _, err := mysqlParser.ParseSQL(string(tc.query))
			require.Error(t, err)

			stmts, warns, err := parseSQL(mysqlParser, tc.query)
			require.NoError(t, err)
			require.Empty(t, warns)
			require.Len(t, stmts, 1)
			tc.assert(t, stmts[0])
		})
	}
}

func TestAlterTableTypes(t *testing.T) {
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}

	// addColumnFieldDescription parses `ALTER TABLE t ADD COLUMN c <colDef>`
	// and builds the same FieldDescription processAlterTableQuery emits.
	addColumnFieldDescription := func(t *testing.T, colDef string) *protos.FieldDescription {
		t.Helper()
		stmts, warns, err := parseSQL(parser.New(), []byte("ALTER TABLE t ADD COLUMN c "+colDef))
		require.NoError(t, err)
		require.Empty(t, warns)
		require.Len(t, stmts, 1)
		alter, ok := stmts[0].(*ast.AlterTableStmt)
		require.True(t, ok)
		require.Len(t, alter.Specs, 1)
		require.Len(t, alter.Specs[0].NewColumns, 1)
		col := alter.Specs[0].NewColumns[0]
		require.NotNil(t, col.Tp)
		fd, err := c.fieldDescriptionFromMysqlColumn(col, true, shared.InternalVersion_Latest)
		require.NoError(t, err)
		return fd
	}

	for _, tc := range []struct {
		name         string
		colDef       string
		want         types.QValueKind
		typeModifier int32
		notNull      bool
	}{
		// integers
		{name: "tinyint(1) is boolean", colDef: "TINYINT(1)", want: types.QValueKindBoolean},
		{name: "tinyint", colDef: "TINYINT", want: types.QValueKindInt8},
		{name: "tinyint unsigned", colDef: "TINYINT UNSIGNED", want: types.QValueKindUInt8},
		{name: "smallint", colDef: "SMALLINT", want: types.QValueKindInt16},
		{name: "smallint unsigned", colDef: "SMALLINT UNSIGNED", want: types.QValueKindUInt16},
		{name: "year", colDef: "YEAR", want: types.QValueKindInt16},
		{name: "mediumint", colDef: "MEDIUMINT", want: types.QValueKindInt32},
		{name: "mediumint unsigned", colDef: "MEDIUMINT UNSIGNED", want: types.QValueKindUInt32},
		{name: "int", colDef: "INT", want: types.QValueKindInt32},
		{name: "int unsigned", colDef: "INT UNSIGNED", want: types.QValueKindUInt32},
		{name: "bigint", colDef: "BIGINT", want: types.QValueKindInt64},
		{name: "bigint unsigned", colDef: "BIGINT UNSIGNED", want: types.QValueKindUInt64},
		{name: "bit", colDef: "BIT(8)", want: types.QValueKindUInt64},
		{name: "bit no args", colDef: "BIT", want: types.QValueKindUInt64},

		// floating point and exact numeric
		{name: "float", colDef: "FLOAT", want: types.QValueKindFloat32},
		{name: "double", colDef: "DOUBLE", want: types.QValueKindFloat64},
		{name: "decimal", colDef: "DECIMAL(10,2)", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 2)},
		{name: "numeric", colDef: "NUMERIC(10,2)", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 2)},

		// strings
		{name: "char(10)", colDef: "CHAR(10)", want: types.QValueKindString},
		{name: "char", colDef: "CHAR", want: types.QValueKindString},
		{name: "character", colDef: "CHARACTER", want: types.QValueKindString},
		{name: "character(10)", colDef: "CHARACTER(10)", want: types.QValueKindString},
		{name: "varchar", colDef: "VARCHAR(255)", want: types.QValueKindString},
		{name: "tinytext", colDef: "TINYTEXT", want: types.QValueKindString},
		{name: "text", colDef: "TEXT", want: types.QValueKindString},
		{name: "mediumtext", colDef: "MEDIUMTEXT", want: types.QValueKindString},
		{name: "longtext", colDef: "LONGTEXT", want: types.QValueKindString},
		{name: "set", colDef: "SET('a','b','c')", want: types.QValueKindString},

		// binary
		{name: "binary", colDef: "BINARY(16)", want: types.QValueKindBytes},
		{name: "varbinary", colDef: "VARBINARY(255)", want: types.QValueKindBytes},
		{name: "tinyblob", colDef: "TINYBLOB", want: types.QValueKindBytes},
		{name: "blob", colDef: "BLOB", want: types.QValueKindBytes},
		{name: "mediumblob", colDef: "MEDIUMBLOB", want: types.QValueKindBytes},
		{name: "longblob", colDef: "LONGBLOB", want: types.QValueKindBytes},

		// date and time
		{name: "date", colDef: "DATE", want: types.QValueKindDate},
		{name: "datetime", colDef: "DATETIME", want: types.QValueKindTimestamp},
		{name: "timestamp", colDef: "TIMESTAMP", want: types.QValueKindTimestamp},
		{name: "time", colDef: "TIME", want: types.QValueKindTime},

		// json
		{name: "json", colDef: "JSON", want: types.QValueKindJSON},

		// enum (binlog row metadata available -> Enum, not the Uint16 fallback)
		{name: "enum", colDef: "ENUM('a','b','c')", want: types.QValueKindEnum},

		// vector
		{name: "vector", colDef: "VECTOR(3)", want: types.QValueKindArrayFloat32},

		// Type synonyms: spellings MySQL and MariaDB accept as aliases.
		// QkindFromMysqlColumnType has no case for any of these names — it works because
		// the TiDB parser normalizes each to its canonical InfoSchemaStr
		// (BOOLEAN->tinyint(1), INTEGER->int, REAL->double, SERIAL->bigint unsigned,
		// NVARCHAR->varchar, MariaDB INT1..INT8->the sized int, ...).

		// boolean spellings normalize to tinyint(1)
		{name: "bool", colDef: "BOOL", want: types.QValueKindBoolean},
		{name: "boolean", colDef: "BOOLEAN", want: types.QValueKindBoolean},

		// integer spellings
		{name: "integer", colDef: "INTEGER", want: types.QValueKindInt32},
		{name: "integer unsigned", colDef: "INTEGER UNSIGNED", want: types.QValueKindUInt32},
		// MariaDB int synonyms INT1..INT8 / MIDDLEINT map to the sized integer
		{name: "int1 -> tinyint", colDef: "INT1", want: types.QValueKindInt8},
		{name: "int2 -> smallint", colDef: "INT2", want: types.QValueKindInt16},
		{name: "int3 -> mediumint", colDef: "INT3", want: types.QValueKindInt32},
		{name: "int4 -> int", colDef: "INT4", want: types.QValueKindInt32},
		{name: "int8 -> bigint", colDef: "INT8", want: types.QValueKindInt64},
		{name: "middleint -> mediumint", colDef: "MIDDLEINT", want: types.QValueKindInt32},
		// SERIAL is BIGINT UNSIGNED ... AUTO_INCREMENT UNIQUE
		{name: "serial -> bigint unsigned", colDef: "SERIAL", want: types.QValueKindUInt64, notNull: true},

		// exact numeric spellings normalize to decimal
		{name: "dec", colDef: "DEC(10,2)", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 2)},
		{name: "fixed", colDef: "FIXED(10,2)", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 2)},
		// Bracketless decimal family defaults to decimal(10,0) (the (M,D) is cut away anyway).
		{name: "decimal no args", colDef: "DECIMAL", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 0)},
		{name: "numeric no args", colDef: "NUMERIC", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 0)},
		{name: "dec no args", colDef: "DEC", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 0)},
		{name: "fixed no args", colDef: "FIXED", want: types.QValueKindNumeric, typeModifier: datatypes.MakeNumericTypmod(10, 0)},

		// approximate numeric spellings normalize to double
		{name: "double precision", colDef: "DOUBLE PRECISION", want: types.QValueKindFloat64},
		{name: "real", colDef: "REAL", want: types.QValueKindFloat64},
		// MariaDB FLOAT4/FLOAT8 synonyms normalize to float/double.
		{name: "float4 -> float", colDef: "FLOAT4", want: types.QValueKindFloat32},
		{name: "float8 -> double", colDef: "FLOAT8", want: types.QValueKindFloat64},

		// char spellings normalize to char
		{name: "character(10)", colDef: "CHARACTER(10)", want: types.QValueKindString},
		{name: "character", colDef: "CHARACTER", want: types.QValueKindString},
		{name: "nchar", colDef: "NCHAR(10)", want: types.QValueKindString},
		{name: "national char", colDef: "NATIONAL CHAR(10)", want: types.QValueKindString},

		// varchar spellings normalize to varchar
		{name: "character varying", colDef: "CHARACTER VARYING(255)", want: types.QValueKindString},
		{name: "nvarchar", colDef: "NVARCHAR(255)", want: types.QValueKindString},
		{name: "national varchar", colDef: "NATIONAL VARCHAR(255)", want: types.QValueKindString},
		// more MariaDB varchar spellings (all normalize to varchar)
		{name: "char varying", colDef: "CHAR VARYING(255)", want: types.QValueKindString},
		{name: "varcharacter", colDef: "VARCHARACTER(255)", want: types.QValueKindString},
		{name: "national char varying", colDef: "NATIONAL CHAR VARYING(255)", want: types.QValueKindString},
		{name: "national character varying", colDef: "NATIONAL CHARACTER VARYING(255)", want: types.QValueKindString},
		{name: "national varcharacter", colDef: "NATIONAL VARCHARACTER(255)", want: types.QValueKindString},
		{name: "nchar varchar", colDef: "NCHAR VARCHAR(255)", want: types.QValueKindString},
		{name: "nchar varying", colDef: "NCHAR VARYING(255)", want: types.QValueKindString},
		{name: "nchar varcharacter", colDef: "NCHAR VARCHARACTER(255)", want: types.QValueKindString},

		// MariaDB NATIONAL CHARACTER normalizes to char
		{name: "national character", colDef: "NATIONAL CHARACTER(10)", want: types.QValueKindString},

		// MariaDB LONG / LONG VARCHAR and friends normalize to mediumtext
		{name: "long", colDef: "LONG", want: types.QValueKindString},
		{name: "long varchar", colDef: "LONG VARCHAR", want: types.QValueKindString},
		{name: "long char varying", colDef: "LONG CHAR VARYING", want: types.QValueKindString},
		{name: "long character varying", colDef: "LONG CHARACTER VARYING", want: types.QValueKindString},
		{name: "long varcharacter", colDef: "LONG VARCHARACTER", want: types.QValueKindString},
		// LONG VARBINARY normalizes to mediumblob
		{name: "long varbinary", colDef: "LONG VARBINARY", want: types.QValueKindBytes},

		// Display widths: the (M) on integers is parsed away (we cut at "(").
		{name: "tinyint width", colDef: "TINYINT(4)", want: types.QValueKindInt8},
		{name: "smallint width", colDef: "SMALLINT(5)", want: types.QValueKindInt16},
		{name: "mediumint width", colDef: "MEDIUMINT(8)", want: types.QValueKindInt32},
		{name: "int width", colDef: "INT(11)", want: types.QValueKindInt32},
		{name: "integer width", colDef: "INTEGER(11)", want: types.QValueKindInt32},
		{name: "bigint width", colDef: "BIGINT(20)", want: types.QValueKindInt64},

		// ZEROFILL implies UNSIGNED; QkindFromMysqlColumnType strips both suffixes.
		{name: "int zerofill", colDef: "INT ZEROFILL", want: types.QValueKindUInt32},
		{name: "int width zerofill", colDef: "INT(11) ZEROFILL", want: types.QValueKindUInt32},
		{name: "bigint zerofill", colDef: "BIGINT ZEROFILL", want: types.QValueKindUInt64},

		// YEAR width.
		{name: "year(4)", colDef: "YEAR(4)", want: types.QValueKindInt16},

		// Floating point with precision/scale and unsigned modifiers.
		{name: "float(m,d)", colDef: "FLOAT(10,2)", want: types.QValueKindFloat32},
		{name: "float unsigned", colDef: "FLOAT UNSIGNED", want: types.QValueKindFloat32},
		{name: "double(m,d)", colDef: "DOUBLE(10,2)", want: types.QValueKindFloat64},
		{name: "double unsigned", colDef: "DOUBLE UNSIGNED", want: types.QValueKindFloat64},
		{name: "double precision(m,d)", colDef: "DOUBLE PRECISION(10,2)", want: types.QValueKindFloat64},

		// FLOAT(p) single-precision form: p<=24 stays float, p>=25 normalizes to double.
		{name: "float(p) p<=24 is float", colDef: "FLOAT(24)", want: types.QValueKindFloat32},
		{name: "float(p) p>=25 is double", colDef: "FLOAT(25)", want: types.QValueKindFloat64},

		// Character types without an explicit length normalize to length 1.
		{name: "char without length", colDef: "CHAR CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", want: types.QValueKindString},
		{name: "nchar without length", colDef: "NCHAR", want: types.QValueKindString},
		{name: "national char without length", colDef: "NATIONAL CHAR", want: types.QValueKindString},

		// Binary without length normalizes to binary(1); blob with length stays bytes.
		{name: "binary without length", colDef: "BINARY", want: types.QValueKindBytes},
		{name: "blob(M)", colDef: "BLOB(100)", want: types.QValueKindBytes},

		// CHARACTER SET binary changes char/varchar/text into binary/blob types.
		{name: "char charset binary", colDef: "CHAR(10) CHARACTER SET binary", want: types.QValueKindBytes},
		{name: "varchar charset binary", colDef: "VARCHAR(10) CHARACTER SET binary", want: types.QValueKindBytes},
		{name: "text charset binary", colDef: "TEXT CHARACTER SET binary", want: types.QValueKindBytes},

		// Non-binary charset / collate / (deprecated) binary modifiers on string-ish types
		// don't change the qkind — they only affect collation, which we don't key off here.
		{name: "varchar charset", colDef: "VARCHAR(10) CHARACTER SET utf8mb4", want: types.QValueKindString},
		{name: "varchar collate", colDef: "VARCHAR(10) COLLATE utf8mb4_bin", want: types.QValueKindString},
		{name: "varchar charset collate", colDef: "VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", want: types.QValueKindString},
		{name: "text charset", colDef: "TEXT CHARACTER SET latin1", want: types.QValueKindString},
		{name: "enum charset", colDef: "ENUM('a','b') CHARACTER SET utf8mb4 COLLATE utf8mb4_bin", want: types.QValueKindEnum},
		{name: "set collate", colDef: "SET('a','b') COLLATE utf8mb4_bin", want: types.QValueKindString},
		// The deprecated BINARY modifier only forces binary collation; the parser strips it,
		// so the qkind is unaffected (it is NOT the BINARY column type).
		{name: "varchar binary modifier", colDef: "VARCHAR(10) BINARY", want: types.QValueKindString},
		{name: "text binary modifier", colDef: "TEXT BINARY", want: types.QValueKindString},
		{name: "enum binary modifier", colDef: "ENUM('a','b') BINARY", want: types.QValueKindEnum},
		{name: "set binary modifier", colDef: "SET('a','b') BINARY", want: types.QValueKindString},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typeModifier := int32(-1)
			if tc.typeModifier != 0 {
				typeModifier = tc.typeModifier
			}

			wantFieldDescription := func(nullable bool) *protos.FieldDescription {
				return &protos.FieldDescription{
					Name:         "c",
					Type:         string(tc.want),
					TypeModifier: typeModifier,
					Nullable:     nullable,
				}
			}

			want := wantFieldDescription(!tc.notNull)
			require.Equal(t, want, addColumnFieldDescription(t, tc.colDef))

			require.Equal(t, wantFieldDescription(false), addColumnFieldDescription(t, tc.colDef+" NOT NULL"))
		})
	}
}

func TestAlterTableAddColumnDefault(t *testing.T) {
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}

	// want is nil for a column with no default, and for one whose default we decline to translate
	for _, tc := range []struct {
		name   string
		colDef string
		want   *string
	}{
		// integers, including the unary sign wrapper the parser emits for signed literals
		{name: "int", colDef: "INT DEFAULT 5", want: new("5")},
		{name: "int negative", colDef: "INT DEFAULT -1", want: new("-1")},
		{name: "int explicit positive", colDef: "INT DEFAULT +7", want: new("7")},
		{name: "int not null", colDef: "INT NOT NULL DEFAULT 0", want: new("0")},
		{name: "bigint unsigned max", colDef: "BIGINT UNSIGNED DEFAULT 18446744073709551615", want: new("18446744073709551615")},
		// the magnitude exceeds int64, so it arrives as a uint64 datum behind the unary minus
		{name: "bigint min", colDef: "BIGINT DEFAULT -9223372036854775808", want: new("-9223372036854775808")},
		{name: "boolean true", colDef: "TINYINT(1) DEFAULT TRUE", want: new("1")},
		{name: "boolean false", colDef: "TINYINT(1) DEFAULT FALSE", want: new("0")},

		// scale is preserved: the parser hands these over as *types.MyDecimal
		{name: "decimal", colDef: "DECIMAL(10,2) DEFAULT 1.50", want: new("1.50")},
		{name: "double", colDef: "DOUBLE DEFAULT 3.14", want: new("3.14")},
		{name: "double negative", colDef: "DOUBLE DEFAULT -3.14", want: new("-3.14")},
		{name: "double exponent", colDef: "DOUBLE DEFAULT 1e5", want: new("100000")},

		// strings, quoted with SQL doubling so the literal is dialect neutral
		{name: "varchar", colDef: "VARCHAR(10) DEFAULT 'abc'", want: new("'abc'")},
		{name: "varchar empty", colDef: "VARCHAR(10) DEFAULT ''", want: new("''")},
		{name: "varchar with quote", colDef: "VARCHAR(10) DEFAULT 'it''s'", want: new("'it''s'")},
		{name: "varchar with charset", colDef: "VARCHAR(10) CHARACTER SET utf8mb4 DEFAULT 'x'", want: new("'x'")},
		{name: "date", colDef: "DATE DEFAULT '2020-01-01'", want: new("'2020-01-01'")},
		{name: "enum", colDef: "ENUM('a','b') DEFAULT 'a'", want: new("'a'")},

		// declined: no default at all, or one we refuse to translate
		{name: "no default", colDef: "INT", want: nil},
		{name: "null default", colDef: "INT DEFAULT NULL", want: nil},
		{name: "current timestamp", colDef: "DATETIME DEFAULT CURRENT_TIMESTAMP", want: nil},
		{name: "now", colDef: "DATETIME DEFAULT NOW()", want: nil},
		{name: "current timestamp on update", colDef: "TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP", want: nil},
		{name: "function call", colDef: "CHAR(36) DEFAULT (UUID())", want: nil},
		{name: "bit literal", colDef: "BIT(8) DEFAULT b'101'", want: nil},
		// backslashes and control characters escape differently across dialects
		{name: "string with backslash", colDef: `VARCHAR(10) DEFAULT 'a\\b'`, want: nil},
		{name: "string with tab", colDef: `VARCHAR(10) DEFAULT 'a\tb'`, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, warns, err := parseSQL(parser.New(), []byte("ALTER TABLE t ADD COLUMN c "+tc.colDef))
			require.NoError(t, err)
			require.Empty(t, warns)
			require.Len(t, stmts, 1)
			col := stmts[0].(*ast.AlterTableStmt).Specs[0].NewColumns[0]

			fd, err := c.fieldDescriptionFromMysqlColumn(col, true, shared.InternalVersion_Latest)
			require.NoError(t, err)
			require.Equal(t, tc.want, fd.DefaultExpr)
		})
	}
}

// Enums and sets become an ordinal or bitmask without row metadata, so the member name MySQL
// gives as the default no longer describes a value the destination column can hold.
func TestAlterTableAddColumnDefaultEnumSetWithoutRowMetadata(t *testing.T) {
	lit := func(s string) *string { return &s }
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}

	for _, tc := range []struct {
		name        string
		colDef      string
		rowMetadata bool
		want        *string
	}{
		{name: "enum with row metadata", colDef: "ENUM('a','b') DEFAULT 'b'", rowMetadata: true, want: lit("'b'")},
		{name: "set with row metadata", colDef: "SET('x','y') DEFAULT 'x,y'", rowMetadata: true, want: lit("'x,y'")},
		{name: "enum without row metadata", colDef: "ENUM('a','b') DEFAULT 'b'", want: nil},
		{name: "set without row metadata", colDef: "SET('x','y') DEFAULT 'x,y'", want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, _, err := parseSQL(parser.New(), []byte("ALTER TABLE t ADD COLUMN c "+tc.colDef))
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			col := stmts[0].(*ast.AlterTableStmt).Specs[0].NewColumns[0]

			fd, err := c.fieldDescriptionFromMysqlColumn(col, tc.rowMetadata, shared.InternalVersion_Latest)
			require.NoError(t, err)
			require.Equal(t, tc.want, fd.DefaultExpr)
		})
	}
}

func TestParseSQLAlterTableAddColumnEnumWithoutRowMetadata(t *testing.T) {
	stmts, _, err := parseSQL(parser.New(), []byte("ALTER TABLE t ADD COLUMN c ENUM('a','b','c')"))
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	col := stmts[0].(*ast.AlterTableStmt).Specs[0].NewColumns[0]

	qkind, err := QkindFromMysqlColumnType(col.Tp.InfoSchemaStr(), false, shared.InternalVersion_MySQL5ConvertEnumsToInts)
	require.NoError(t, err)
	require.Equal(t, types.QValueKindUint16Enum, qkind)
}

func TestUnsupportedDDLTypes(t *testing.T) {
	for _, colType := range []string{
		// spatial types
		"GEOMETRY", "POINT", "POLYGON", "LINESTRING", "MULTIPOINT",
		"MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION", "GEOMCOLLECTION",
		// MariaDB-only network/UUID types
		"INET4", "INET6", "UUID",
		// MariaDB/Oracle-mode aliases the TiDB parser doesn't accept. The ones with a scalar
		// mapping (CHAR BYTE/RAW->bytes, CLOB->text, VARCHAR2->varchar, XMLTYPE->text,
		// NUMBER->numeric) are still handled directly by QkindFromMysqlColumnType, see
		// TestQkindFromMysSQLTypeForUnsupportedDDLTypes.
		"CHAR BYTE", "RAW", "CLOB", "VARCHAR2", "XMLTYPE", "NUMBER",
	} {
		t.Run(colType, func(t *testing.T) {
			_, _, err := parseSQL(parser.New(), []byte("ALTER TABLE t ADD COLUMN c "+colType))
			require.Error(t, err)
		})
	}
}

func TestQkindFromMysSQLTypeForUnsupportedDDLTypes(t *testing.T) {
	for _, tc := range []struct {
		ct   string
		want types.QValueKind
	}{
		{"char byte", types.QValueKindBytes}, // BINARY
		{"raw", types.QValueKindBytes},       // VARBINARY (Oracle mode)
		{"clob", types.QValueKindString},     // LONGTEXT (Oracle mode)
		{"varchar2", types.QValueKindString}, // VARCHAR (Oracle mode)
		{"xmltype", types.QValueKindString},  // XML stored as text (MariaDB 12.3+)
		{"number", types.QValueKindNumeric},  // DECIMAL (Oracle mode)
		{"number(10,2)", types.QValueKindNumeric},
		{"inet4", types.QValueKindINET},
		{"inet6", types.QValueKindINET},
		{"uuid", types.QValueKindUUID},
	} {
		t.Run(tc.ct, func(t *testing.T) {
			qkind, err := QkindFromMysqlColumnType(tc.ct, true, shared.InternalVersion_Latest)
			require.NoError(t, err)
			require.Equal(t, tc.want, qkind)
		})
	}
}

func TestShouldReportColumnTypeChange(t *testing.T) {
	for _, tc := range []struct {
		name       string
		schemaKind types.QValueKind
		wireKind   types.QValueKind
		flavor     protos.MySqlFlavor
		want       bool
	}{
		// Same kind is never a change, regardless of flavor.
		{"same kind", types.QValueKindInt32, types.QValueKindInt32, protos.MySqlFlavor_MYSQL_MARIA, false},
		// MariaDB uuid/inet arrive as bytes on the wire: benign, suppressed.
		{"maria uuid as bytes", types.QValueKindUUID, types.QValueKindBytes, protos.MySqlFlavor_MYSQL_MARIA, false},
		{"maria inet as bytes", types.QValueKindINET, types.QValueKindBytes, protos.MySqlFlavor_MYSQL_MARIA, false},
		// Same shape but on MySQL: not the known MariaDB behavior, so report it.
		{"mysql uuid as bytes", types.QValueKindUUID, types.QValueKindBytes, protos.MySqlFlavor_MYSQL_MYSQL, true},
		// A genuine change to/from uuid/inet must still be reported even on MariaDB.
		{"maria uuid to integer", types.QValueKindUUID, types.QValueKindInt32, protos.MySqlFlavor_MYSQL_MARIA, true},
		{"maria inet to string", types.QValueKindINET, types.QValueKindString, protos.MySqlFlavor_MYSQL_MARIA, true},
		// Bytes on the wire for a non-uuid/inet schema kind is a real change.
		{"maria string to bytes", types.QValueKindString, types.QValueKindBytes, protos.MySqlFlavor_MYSQL_MARIA, true},
		// MariaDB stores a JSON column as LONGTEXT, so the binlog reports it as a string: expected, not a change.
		// The same pair on MySQL, or the reverse direction on MariaDB, is still reported.
		{"maria json as string", types.QValueKindJSON, types.QValueKindString, protos.MySqlFlavor_MYSQL_MARIA, false},
		{"mysql json as string", types.QValueKindJSON, types.QValueKindString, protos.MySqlFlavor_MYSQL_MYSQL, true},
		{"maria string to json", types.QValueKindString, types.QValueKindJSON, protos.MySqlFlavor_MYSQL_MARIA, true},
		// Ordinary type change.
		{"int to bigint", types.QValueKindInt32, types.QValueKindInt64, protos.MySqlFlavor_MYSQL_MYSQL, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, shouldReportColumnTypeChange(tc.schemaKind, tc.wireKind, tc.flavor))
		})
	}
}

func TestJSONValidCheckColumn(t *testing.T) {
	t.Parallel()

	for clause, want := range map[string]string{
		`json_valid("j")`:                    "j",
		`json_valid("my col")`:               "my col",
		`json_valid("a") or json_valid("b")`: "",
		`json_valid("a""b")`:                 "",
		`json_valid("")`:                     "",
		`json_length("j") > 0`:               "",
		`"j" is not null`:                    "",
		"json_valid(`j`)":                    "", // the ANSI session never sees backticks
		"":                                   "",
	} {
		got, ok := jsonValidCheckColumn(clause)
		require.Equal(t, want != "", ok, "clause=%q", clause)
		require.Equal(t, want, got, "clause=%q", clause)
	}
}

func TestGetMariaDBJSONColumnsSkipsOldServers(t *testing.T) {
	t.Parallel()

	// no connection: reaching the check_constraints query would fail
	c := &MySqlConnector{
		config:        &protos.MySqlConfig{Flavor: protos.MySqlFlavor_MYSQL_MARIA},
		serverVersion: "10.4.2-MariaDB",
	}
	columns, err := c.getMariaDBJSONColumns(t.Context(), "db", "t", shared.InternalVersion_Latest)
	require.NoError(t, err)
	require.Nil(t, columns)
}

func TestHasLongText(t *testing.T) {
	t.Parallel()

	result := func(columnTypes ...string) *mysql.Result {
		rs := mysql.NewResultset(2)
		for idx, columnType := range columnTypes {
			rs.Values = append(rs.Values, []mysql.FieldValue{
				mysql.NewFieldValue(mysql.FieldValueTypeString, 0, fmt.Appendf(nil, "c%d", idx)),
				mysql.NewFieldValue(mysql.FieldValueTypeString, 0, []byte(columnType)),
			})
		}
		return mysql.NewResult(rs)
	}

	require.True(t, hasLongText(result("int(11)", "longtext"), nil))
	require.True(t, hasLongText(result("LONGTEXT"), nil))
	require.False(t, hasLongText(result("int(11)", "text", "mediumtext", "varchar(10)"), nil))
	require.False(t, hasLongText(result(), nil))
	// an excluded LONGTEXT column does not count, another one still does
	require.False(t, hasLongText(result("int(11)", "longtext"), []string{"c1"}))
	require.True(t, hasLongText(result("longtext", "longtext"), []string{"c1"}))
}

func TestClassifyOnlineSchemaMigrationTool(t *testing.T) {
	for _, tc := range []struct {
		name     string
		oldTable string
		newTable string
		want     string
	}{
		{"gh-ost", "_users_gho", "users", OnlineSchemaMigrationToolGhOst},
		{"pt-osc", "_users_new", "users", OnlineSchemaMigrationToolPtOsc},
		{"plain rename", "users_backup", "users", OnlineSchemaMigrationToolOther},
		{"gh-ost del table is not the target", "_users_del", "users", OnlineSchemaMigrationToolOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, classifyOnlineSchemaMigrationTool(tc.oldTable, tc.newTable))
		})
	}
}

func TestParseSQLParsesGhOstRename(t *testing.T) {
	mysqlParser := parser.New()
	// the atomic swap gh-ost issues at the end of a migration
	query := []byte("RENAME TABLE `mydb`.`users` TO `mydb`.`_users_del`, `mydb`.`_users_gho` TO `mydb`.`users`")
	stmts, warns, err := parseSQL(mysqlParser, query)
	require.NoError(t, err)
	require.Empty(t, warns)
	require.Len(t, stmts, 1)

	rename, ok := stmts[0].(*ast.RenameTableStmt)
	require.True(t, ok)
	require.Len(t, rename.TableToTables, 2)

	// the rename that lands on the tracked table is the ghost table swap
	swap := rename.TableToTables[1]
	require.Equal(t, "users", swap.NewTable.Name.String())
	require.Equal(t, "_users_gho", swap.OldTable.Name.String())
	require.Equal(t, OnlineSchemaMigrationToolGhOst,
		classifyOnlineSchemaMigrationTool(swap.OldTable.Name.String(), swap.NewTable.Name.String()))
}

// newMetricsTestOtelManager builds an OtelManager backed by a ManualReader so tests
// can collect and assert recorded metric values without a real exporter.
func newMetricsTestOtelManager(t *testing.T) (*otel_metrics.OtelManager, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	om := &otel_metrics.OtelManager{
		MetricsProvider:    provider,
		Meter:              provider.Meter("test"),
		Int64CountersCache: make(map[string]metric.Int64Counter),
	}
	counter, err := om.GetOrInitInt64Counter(otel_metrics.BuildMetricName(otel_metrics.OnlineSchemaMigrationsName))
	require.NoError(t, err)
	om.Metrics.OnlineSchemaMigrationsCounter = counter
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return om, reader
}

// collectOnlineSchemaMigrationCounts collects the online_schema_migrations counter and
// returns its value bucketed by the `tool` attribute.
func collectOnlineSchemaMigrationCounts(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))

	wantName := otel_metrics.BuildMetricName(otel_metrics.OnlineSchemaMigrationsName)
	counts := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != wantName {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "expected Int64 sum for %s", wantName)
			for _, dp := range sum.DataPoints {
				tool, _ := dp.Attributes.Value(otel_metrics.OnlineSchemaMigrationTool)
				source, _ := dp.Attributes.Value(otel_metrics.SourcePeerType)
				require.Equal(t, "mysql", source.AsString())
				counts[tool.AsString()] += dp.Value
			}
		}
	}
	return counts
}

func TestProcessRenameTableQueryMetric(t *testing.T) {
	ctx := t.Context()
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}

	parseRename := func(query string) *ast.RenameTableStmt {
		t.Helper()
		stmts, _, err := parseSQL(parser.New(), []byte(query))
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		rename, ok := stmts[0].(*ast.RenameTableStmt)
		require.True(t, ok)
		return rename
	}

	for _, tc := range []struct {
		name  string
		query string
		want  map[string]int64
	}{
		{
			name: "gh-ost cutover on tracked table increments once",
			// full gh-ost atomic swap: only the `_users_gho -> users` pair lands on a tracked table
			query: "RENAME TABLE `mydb`.`users` TO `mydb`.`_users_del`, `mydb`.`_users_gho` TO `mydb`.`users`",
			want:  map[string]int64{OnlineSchemaMigrationToolGhOst: 1},
		},
		{
			name:  "pt-online-schema-change cutover",
			query: "RENAME TABLE `mydb`.`users` TO `mydb`.`_users_old`, `mydb`.`_users_new` TO `mydb`.`users`",
			want:  map[string]int64{OnlineSchemaMigrationToolPtOsc: 1},
		},
		{
			name: "schema falls back to event schema",
			// no schema qualifier on the statement; resolved from the event's schema
			query: "RENAME TABLE `users` TO `_users_del`, `_users_gho` TO `users`",
			want:  map[string]int64{OnlineSchemaMigrationToolGhOst: 1},
		},
		{
			name: "rename into untracked table is ignored",
			// neither target is a table we replicate
			query: "RENAME TABLE `mydb`.`orders` TO `mydb`.`orders_archive`",
			want:  map[string]int64{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			om, reader := newMetricsTestOtelManager(t)
			req := &model.PullRecordsRequest[model.RecordItems]{
				TableNameMapping: map[string]model.SourceTableMapping{"mydb.users": {Name: "users_dst"}},
			}
			c.processRenameTableQuery(ctx, om, req, parseRename(tc.query), "mydb")

			require.Equal(t, tc.want, collectOnlineSchemaMigrationCounts(t, ctx, reader))
		})
	}
}

func TestPipeTablesDecodeRowsEvent(t *testing.T) {
	const tableID = 42
	tables := pipeTables{"db.in_pipe": {}}

	binlogEvent := func(eventType replication.EventType, body []byte) []byte {
		event := make([]byte, replication.EventHeaderSize, replication.EventHeaderSize+len(body))
		event[4] = byte(eventType)
		binary.LittleEndian.PutUint32(event[9:], uint32(cap(event))) // event size
		return append(event, body...)
	}

	// Encodes a positive DECIMAL(23,6) value the way MySQL stores it: the leading 8 integral digits,
	// the next 9 integral digits, and the 6 fractional digits, as big-endian groups of 4, 4 and 3 bytes.
	// A valid full 9-digit group never exceeds 999999999.
	decimal23x6 := func(leading uint32, full uint32, fraction uint32) []byte {
		b := binary.BigEndian.AppendUint32(nil, leading)
		b = binary.BigEndian.AppendUint32(b, full)
		b = append(b, byte(fraction>>16), byte(fraction>>8), byte(fraction))
		b[0] |= 0x80 // sign bit set means positive
		return b
	}

	// Parses a binlog with a DELETE of one row from db.<table>, a table with a single DECIMAL(23,6) column.
	parseDeleteRowsEvent := func(t *testing.T, table string, decimal []byte) (*replication.RowsEvent, error) {
		t.Helper()
		parser := replication.NewBinlogParser()
		parser.SetRowsEventDecodeFunc(tables.decodeRowsEvent)

		serverVersion := make([]byte, 50)
		copy(serverVersion, "5.0.0") // predates binlog checksums
		_, err := parser.Parse(binlogEvent(replication.FORMAT_DESCRIPTION_EVENT, slices.Concat(
			[]byte{4, 0}, // binlog version
			serverVersion,
			[]byte{0, 0, 0, 0}, // created timestamp
			[]byte{replication.EventHeaderSize},
			bytes.Repeat([]byte{8}, 40), // post-header lengths, any other than 6 means 6-byte table ids
		)))
		require.NoError(t, err)

		_, err = parser.Parse(binlogEvent(replication.TABLE_MAP_EVENT, slices.Concat(
			[]byte{tableID, 0, 0, 0, 0, 0},
			[]byte{0, 0}, // flags
			[]byte{2, 'd', 'b', 0},
			[]byte{byte(len(table))}, []byte(table), []byte{0},
			[]byte{1, mysql.MYSQL_TYPE_NEWDECIMAL}, // column count, types
			[]byte{2, 23, 6},                       // metadata length, precision, scale
			[]byte{0},                              // nullable columns bitmap
		)))
		require.NoError(t, err)

		ev, err := parser.Parse(binlogEvent(replication.DELETE_ROWS_EVENTv2, slices.Concat(
			[]byte{tableID, 0, 0, 0, 0, 0},
			[]byte{0, 0},   // flags
			[]byte{2, 0},   // extra data length
			[]byte{1, 0b1}, // column count, present columns bitmap
			[]byte{0},      // row null bitmap
			decimal,
		)))
		if err != nil {
			return nil, err
		}
		return ev.Event.(*replication.RowsEvent), nil
	}

	// go-mysql zero-pads the full group to 9 digits, so a value of 10 digits panics with a negative slice bound.
	// The padding only happens after a non-zero leading group.
	valid := decimal23x6(1, 2, 3)
	invalid := decimal23x6(1, math.MaxUint32, 3)

	t.Run("decodes rows of tables in the pipe", func(t *testing.T) {
		ev, err := parseDeleteRowsEvent(t, "in_pipe", valid)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"1000000002.000003"}}, ev.Rows)
	})

	t.Run("reports undecodable rows of tables in the pipe", func(t *testing.T) {
		_, err := parseDeleteRowsEvent(t, "in_pipe", invalid)
		require.ErrorContains(t, err, "slice bounds out of range [:-1]")
	})

	t.Run("skips rows of tables outside the pipe", func(t *testing.T) {
		ev, err := parseDeleteRowsEvent(t, "outside_pipe", invalid)
		require.NoError(t, err)
		require.Equal(t, "db.outside_pipe", qualifiedTableName(ev.Table))
		require.Empty(t, ev.Rows)
	})
}

func TestCheckPreviousGTIDs(t *testing.T) {
	c := &MySqlConnector{logger: log.NewStructuredLogger(slog.Default())}
	const u1 = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	const u2 = "8c8d2f3a-4b1e-11ee-be56-0242ac120002"

	for _, tc := range []struct {
		name     string
		streamed string
		previous string
		gap      bool
	}{
		// stream started past u1:94871 because a file's Previous_gtids omitted it
		{name: "skipped transaction", streamed: u1 + ":1-94870:94872-94900", previous: u1 + ":1-94871", gap: true},
		{name: "skipped by a never-streamed UUID", streamed: u1 + ":1-94900", previous: u1 + ":1-94900," + u2 + ":1-5", gap: true},
		{name: "streamed past previous", streamed: u1 + ":1-94900", previous: u1 + ":1-94871"},
		{name: "equal", streamed: u1 + ":1-94871", previous: u1 + ":1-94871"},
		{name: "multiple UUIDs", streamed: u1 + ":1-10," + u2 + ":1-7", previous: u1 + ":1-10," + u2 + ":1-5"},
		{name: "gap in gtid_executed kept by both", streamed: u1 + ":1-10:20-30", previous: u1 + ":1-10:20-25"},
		{name: "first binlog", streamed: u1 + ":1-3", previous: ""},
		{name: "tagged", streamed: u1 + ":1-10:mytag:1-7", previous: u1 + ":1-10:mytag:1-5"},
		{name: "skipped tagged transaction", streamed: u1 + ":1-10:mytag:1-3:5-7", previous: u1 + ":1-10:mytag:1-5", gap: true},
		{name: "tag streamed untagged", streamed: u1 + ":1-10", previous: u1 + ":1-10:mytag:1-5", gap: true},
		{name: "UUID with only tagged GTIDs", streamed: u1 + ":1-10," + u2 + ":mytag:1-5", previous: u1 + ":1-10," + u2 + ":mytag:1-3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streamed, err := mysql.ParseMysqlGTIDSet(tc.streamed)
			require.NoError(t, err)
			err = c.checkPreviousGTIDs(streamed, &replication.PreviousGTIDsEvent{GTIDSets: tc.previous}, "mysql-bin.001672")
			if !tc.gap {
				require.NoError(t, err)
				return
			}
			gapErr, ok := errors.AsType[*exceptions.MySQLGTIDGapError](err)
			require.True(t, ok, "expected MySQLGTIDGapError, got %v", err)
			require.Equal(t, &exceptions.MySQLGTIDGapError{
				BinlogFile:    "mysql-bin.001672",
				PreviousGTIDs: tc.previous,
				StreamedGTIDs: streamed.String(),
			}, gapErr)
		})
	}

	streamed, err := mysql.ParseMysqlGTIDSet(u1 + ":1-10")
	require.NoError(t, err)
	err = c.checkPreviousGTIDs(streamed, &replication.PreviousGTIDsEvent{GTIDSets: ":mytag:1-5"}, "mysql-bin.001672")
	require.ErrorContains(t, err, `failed to parse Previous_gtids ":mytag:1-5" of binlog mysql-bin.001672`)
}
