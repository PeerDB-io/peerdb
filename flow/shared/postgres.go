package shared

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	pgvectorpgx "github.com/pgvector/pgvector-go/pgx"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

type PGVersion int32

const (
	POSTGRES_12 PGVersion = 120000
	POSTGRES_13 PGVersion = 130000
	POSTGRES_14 PGVersion = 140000
	POSTGRES_15 PGVersion = 150000
	POSTGRES_16 PGVersion = 160000
	POSTGRES_17 PGVersion = 170000
	POSTGRES_18 PGVersion = 180000
	POSTGRES_19 PGVersion = 190000
)

// ConnectPostgres creates a connection with timestamp decoding in UTC.
func ConnectPostgres(ctx context.Context, config *pgx.ConnConfig) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	registerUTCTimeTypes(conn.TypeMap())
	return conn, nil
}

// NewPostgresTypeMap creates a standalone type map with timestamp decoding in UTC.
func NewPostgresTypeMap() *pgtype.Map {
	typeMap := pgtype.NewMap()
	registerUTCTimeTypes(typeMap)
	return typeMap
}

func registerUTCTimeTypes(typeMap *pgtype.Map) {
	timestamp := &pgtype.Type{Name: "timestamp", OID: pgtype.TimestampOID, Codec: &pgtype.TimestampCodec{ScanLocation: time.UTC}}
	timestamptz := &pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &pgtype.TimestamptzCodec{ScanLocation: time.UTC}}
	tsrange := &pgtype.Type{Name: "tsrange", OID: pgtype.TsrangeOID, Codec: &pgtype.RangeCodec{ElementType: timestamp}}
	tstzrange := &pgtype.Type{Name: "tstzrange", OID: pgtype.TstzrangeOID, Codec: &pgtype.RangeCodec{ElementType: timestamptz}}
	tsmultirange := &pgtype.Type{Name: "tsmultirange", OID: pgtype.TsmultirangeOID, Codec: &pgtype.MultirangeCodec{ElementType: tsrange}}
	tstzmultirange := &pgtype.Type{
		Name: "tstzmultirange", OID: pgtype.TstzmultirangeOID, Codec: &pgtype.MultirangeCodec{ElementType: tstzrange},
	}
	typeMap.RegisterTypes([]*pgtype.Type{timestamp, timestamptz, tsrange, tstzrange, tsmultirange, tstzmultirange})

	// Container codecs retain element pointers, so replacing only the scalar types is insufficient.
	// Leave multirange arrays unregistered so PeerDB keeps PostgreSQL's original text formatting.
	for _, array := range []struct { //nolint:govet // fieldalignment: keep OIDs first in this small registration table.
		oid     uint32
		element *pgtype.Type
	}{
		{pgtype.TimestampArrayOID, timestamp},
		{pgtype.TimestamptzArrayOID, timestamptz},
		{pgtype.TsrangeArrayOID, tsrange},
		{pgtype.TstzrangeArrayOID, tstzrange},
	} {
		typeMap.RegisterType(&pgtype.Type{
			Name:  "_" + array.element.Name,
			OID:   array.oid,
			Codec: &pgtype.ArrayCodec{ElementType: array.element},
		})
	}
}

func RegisterExtensions(ctx context.Context, conn *pgx.Conn, version uint32) error {
	var hstoreOID *uint32
	var vectorOID *uint32
	var halfvecOID *uint32
	var sparsevecOID *uint32
	if err := conn.QueryRow(
		ctx, "select to_regtype('hstore')::oid,to_regtype('vector')::oid,to_regtype('halfvec')::oid,to_regtype('sparsevec')::oid",
	).Scan(&hstoreOID, &vectorOID, &halfvecOID, &sparsevecOID); err != nil {
		return err
	}

	typeMap := conn.TypeMap()
	if hstoreOID != nil {
		typeMap.RegisterType(&pgtype.Type{Name: "hstore", OID: *hstoreOID, Codec: pgtype.HstoreCodec{}})
	}

	if version >= InternalVersion_PgVectorAsFloatArray {
		if vectorOID != nil {
			typeMap.RegisterType(&pgtype.Type{Name: "vector", OID: *vectorOID, Codec: pgvectorpgx.VectorCodec{}})
			if halfvecOID != nil {
				typeMap.RegisterType(&pgtype.Type{Name: "halfvec", OID: *halfvecOID, Codec: pgvectorpgx.HalfVectorCodec{}})
			}
			if sparsevecOID != nil {
				typeMap.RegisterType(&pgtype.Type{Name: "sparsevec", OID: *sparsevecOID, Codec: pgvectorpgx.SparseVectorCodec{}})
			}
		}
	}

	return nil
}

func GetMajorVersion(ctx context.Context, conn *pgx.Conn) (PGVersion, error) {
	var version int32
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::INTEGER").Scan(&version); err != nil {
		return 0, fmt.Errorf("failed to get server version: %w", err)
	}

	return PGVersion(version), nil
}

func RollbackTx(tx pgx.Tx, logger log.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		logger.Error("error while rolling back transaction", slog.Any("error", err))
	}
}

func IsSQLStateError(err error, sqlStates ...string) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && slices.Contains(sqlStates, pgErr.Code)
}

func IsSQLStateErrorSubstring(err error, sqlState string, substring string) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == sqlState && strings.Contains(pgErr.Error(), substring)
}

type CatalogPool struct {
	Pool *pgxpool.Pool
}

type CatalogRow struct {
	Row pgx.Row
}

type CatalogRows struct {
	Rows pgx.Rows
}

type CatalogTx struct {
	Tx pgx.Tx
}

func (p CatalogPool) Ping(ctx context.Context) error {
	if err := p.Pool.Ping(ctx); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (p CatalogPool) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	r, err := p.Pool.Exec(ctx, sql, arguments...)
	if err != nil {
		return r, exceptions.NewCatalogError(err)
	}
	return r, nil
}

func (p CatalogPool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return CatalogRow{p.Pool.QueryRow(ctx, sql, args...)}
}

func (p CatalogPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := p.Pool.Query(ctx, sql, args...)
	if err != nil {
		return CatalogRows{rows}, exceptions.NewCatalogError(err)
	}
	return CatalogRows{rows}, nil
}

func (p CatalogPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.BeginTx(ctx, pgx.TxOptions{})
}

func (p CatalogPool) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, txOptions)
	if err != nil {
		return CatalogTx{tx}, exceptions.NewCatalogError(err)
	}
	return CatalogTx{tx}, nil
}

func (row CatalogRow) Scan(dest ...any) error {
	if err := row.Row.Scan(dest...); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (rows CatalogRows) Close() {
	rows.Rows.Close()
}

func (rows CatalogRows) Err() error {
	if err := rows.Rows.Err(); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (rows CatalogRows) CommandTag() pgconn.CommandTag {
	return rows.Rows.CommandTag()
}

func (rows CatalogRows) FieldDescriptions() []pgconn.FieldDescription {
	return rows.Rows.FieldDescriptions()
}

func (rows CatalogRows) Next() bool {
	return rows.Rows.Next()
}

func (rows CatalogRows) Scan(dest ...any) error {
	if err := rows.Rows.Scan(dest...); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (rows CatalogRows) Values() ([]any, error) {
	res, err := rows.Rows.Values()
	if err != nil {
		return res, exceptions.NewCatalogError(err)
	}
	return res, nil
}

func (rows CatalogRows) RawValues() [][]byte {
	return rows.Rows.RawValues()
}

func (rows CatalogRows) Conn() *pgx.Conn {
	return rows.Rows.Conn()
}

func (rows CatalogRows) TypeMap() *pgtype.Map {
	return rows.Rows.TypeMap()
}

func (tx CatalogTx) Begin(ctx context.Context) (pgx.Tx, error) {
	subtx, err := tx.Tx.Begin(ctx)
	if err != nil {
		return CatalogTx{tx}, exceptions.NewCatalogError(err)
	}
	return subtx, nil
}

func (tx CatalogTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (tx CatalogTx) Rollback(ctx context.Context) error {
	if err := tx.Tx.Rollback(ctx); err != nil {
		return exceptions.NewCatalogError(err)
	}
	return nil
}

func (tx CatalogTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	val, err := tx.Tx.CopyFrom(ctx, tableName, columnNames, rowSrc)
	if err != nil {
		return val, exceptions.NewCatalogError(err)
	}
	return val, nil
}

func (tx CatalogTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return tx.Tx.SendBatch(ctx, b)
}

func (tx CatalogTx) LargeObjects() pgx.LargeObjects {
	return tx.Tx.LargeObjects()
}

func (tx CatalogTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return tx.Tx.Prepare(ctx, name, sql)
}

func (tx CatalogTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return tx.Tx.Exec(ctx, sql, arguments...)
}

func (tx CatalogTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := tx.Tx.Query(ctx, sql, args...)
	if err != nil {
		return CatalogRows{rows}, exceptions.NewCatalogError(err)
	}
	return CatalogRows{rows}, err
}

func (tx CatalogTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return CatalogRow{tx.Tx.QueryRow(ctx, sql, args...)}
}

func (tx CatalogTx) Conn() *pgx.Conn {
	return tx.Tx.Conn()
}

const (
	psSearch = iota
	psSearch2
	psQuoted
	psQuotedEscape
	psUnquoted
	psUnquotedEscape
	psN
	psNU
	psNUL
	psNULL
)

// see array_in from postgres
func ParsePgArrayStringToStringSlice(data string, delim byte) []string {
	return ParsePgArrayToStringSlice(UnsafeFastStringToReadOnlyBytes(data), delim)
}

func ParsePgArrayToStringSlice(data []byte, delim byte) []string {
	var result []string
	var sb []byte
	ps := psSearch2
	for _, ch := range data {
	retry:
		switch ps {
		case psSearch:
			if ch == delim {
				result = append(result, "")
			} else if ch == '}' {
				ps = psSearch2
			} else if ch == '"' {
				ps = psQuoted
			} else if ch == '\\' {
				ps = psUnquotedEscape
			} else if ch == 'N' {
				ps = psN
			} else if ch != '{' && ch != ' ' && ch != '\t' && ch != '\n' && ch != '\v' && ch != '\f' && ch != '\r' {
				sb = append(sb, ch)
				ps = psUnquoted
			}
		case psSearch2:
			if ch == '{' {
				ps = psSearch
			}
		case psQuoted:
			if ch == '\\' {
				ps = psQuotedEscape
			} else if ch == '"' {
				ps = psUnquoted
			} else {
				sb = append(sb, ch)
			}
		case psUnquoted:
			if ch == '\\' {
				ps = psUnquotedEscape
			} else if ch == '"' {
				ps = psQuoted
			} else if ch == delim || ch == '}' {
				result = append(result, string(sb))
				sb = sb[:0]
				if ch == '}' {
					ps = psSearch2
				} else {
					ps = psSearch
				}
			} else {
				sb = append(sb, ch)
			}
		case psQuotedEscape:
			sb = append(sb, ch)
			ps = psQuoted
		case psUnquotedEscape:
			sb = append(sb, ch)
			ps = psUnquoted
		case psN:
			if ch == 'U' {
				ps = psNU
			} else {
				sb = append(sb, 'N')
				ps = psUnquoted
				goto retry
			}
		case psNU:
			if ch == 'L' {
				ps = psNUL
			} else {
				sb = append(sb, 'N', 'U')
				ps = psUnquoted
				goto retry
			}
		case psNUL:
			if ch == 'L' {
				ps = psNULL
			} else {
				sb = append(sb, 'N', 'U', 'L')
				ps = psUnquoted
				goto retry
			}
		case psNULL:
			if ch == delim || ch == '}' {
				result = append(result, "")
				if ch == '}' {
					ps = psSearch2
				} else {
					ps = psSearch
				}
			} else {
				sb = append(sb, 'N', 'U', 'L', 'L')
				ps = psUnquoted
				goto retry
			}
		}
	}
	return result
}
