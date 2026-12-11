//go:build tilt

package connpostgres

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// roundTripCounter counts client->server round trips on a connection: a round trip starts with the
// first write after having read from the server (or the first write once counting starts).
// It also records the SQL pgx sends while counting, to explain the count.
type roundTripCounter struct {
	stmts    []string
	mu       sync.Mutex
	trips    int
	counting bool
	read     bool
}

func (r *roundTripCounter) start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counting, r.read, r.trips, r.stmts = true, true, 0, nil
}

func (r *roundTripCounter) stop() (int, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counting = false
	return r.trips, r.stmts
}

func (r *roundTripCounter) record(kind string, sql string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counting {
		sql = strings.Join(strings.Fields(sql), " ")
		if len(sql) > 90 {
			sql = sql[:90] + "..."
		}
		r.stmts = append(r.stmts, fmt.Sprintf("[rt %d] %s: %s", r.trips, kind, sql))
	}
}

func (r *roundTripCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.record("query", data.SQL)
	return ctx
}

func (r *roundTripCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *roundTripCounter) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	r.record("batch", fmt.Sprintf("%d queries", data.Batch.Len()))
	return ctx
}

func (r *roundTripCounter) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	r.record("  batch query", data.SQL)
}

func (r *roundTripCounter) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func (r *roundTripCounter) TracePrepareStart(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	r.record("prepare", data.SQL)
	return ctx
}

func (r *roundTripCounter) TracePrepareEnd(context.Context, *pgx.Conn, pgx.TracePrepareEndData) {}

type roundTripConn struct {
	net.Conn
	counter *roundTripCounter
}

func (c roundTripConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.counter.mu.Lock()
		c.counter.read = true
		c.counter.mu.Unlock()
	}
	return n, err
}

func (c roundTripConn) Write(b []byte) (int, error) {
	c.counter.mu.Lock()
	if c.counter.read {
		c.counter.read = false
		if c.counter.counting {
			c.counter.trips++
		}
	}
	c.counter.mu.Unlock()
	return c.Conn.Write(b)
}

// swapInCountingConn replaces c.conn with a connection built from the same config
// (so RuntimeParams like timezone and standard_conforming_strings are kept) whose net.Conn counts round trips.
func swapInCountingConn(ctx context.Context, t *testing.T, c *PostgresConnector) *roundTripCounter {
	t.Helper()
	counter := &roundTripCounter{}
	cfg := c.conn.Config().Copy()
	afterNetConnect := cfg.AfterNetConnect
	cfg.AfterNetConnect = func(ctx context.Context, cfg *pgconn.Config, conn net.Conn) (net.Conn, error) {
		if afterNetConnect != nil {
			var err error
			if conn, err = afterNetConnect(ctx, cfg, conn); err != nil {
				return nil, err
			}
		}
		return roundTripConn{Conn: conn, counter: counter}, nil
	}
	cfg.Tracer = counter
	conn, err := NewPostgresConnFromConfig(ctx, cfg, c.Config.TlsHost, c.rdsAuth, c.cloudSQLDialer, c.ssh)
	require.NoError(t, err)
	setIdleSessionTimeout(ctx, conn, c.logger)
	require.NoError(t, c.conn.Close(ctx))
	c.conn = conn
	return counter
}

// roundTripKind is one kind of destination table, each taking a different normalize path.
// ddl has %[1]s for the table name; raw/expect are per batch (1 then 2), in the applyCase raw format.
type roundTripKind struct {
	ddl    string
	keys   []string
	cols   [][2]string
	raw    [2][]string
	expect [2]string
	full   bool
}

var roundTripKinds = []roundTripKind{
	{ // plain primary key: MERGE
		ddl:  "create table %[1]s(id int primary key, v text); insert into %[1]s values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: [2][]string{
			{`1|{"id":"1","v":"x"}|{}|`, `0|{"id":"3","v":"c"}|{}|`, `2|{"id":"2","v":null}|{"id":"2","v":null}|`},
			{`1|{"id":"1","v":"y"}|{}|`, `2|{"id":"3","v":null}|{"id":"3","v":null}|`},
		},
		expect: [2]string{"1:x 3:c", "1:y"},
	},
	{ // secondary unique index: MERGE under a savepoint, swapping values conflicts and falls back to ordered replay
		ddl:  "create table %[1]s(id int primary key, code text not null unique); insert into %[1]s values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"code", "text"}},
		raw: [2][]string{
			{`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"a"}|{}|`, `1|{"id":"1","code":"b"}|{}|`},
			{`1|{"id":"1","code":"tmp"}|{}|`, `1|{"id":"2","code":"b"}|{}|`, `1|{"id":"1","code":"a"}|{}|`},
		},
		expect: [2]string{"1:b 2:a", "1:a 2:b"},
	},
	{ // replica identity full without a primary key: ordered replay
		ddl:  "create table %[1]s(a int, b text); insert into %[1]s values (1,'x'),(1,'x'),(2,'y')",
		full: true, cols: [][2]string{{"a", "int4"}, {"b", "text"}},
		raw: [2][]string{
			{
				`2|{"a":"1","b":"x"}|{"a":"1","b":"x"}|`, `1|{"a":"2","b":"z"}|{"a":"2","b":"y"}|`,
				`0|{"a":"3","b":"w"}|{}|`,
			},
			{`1|{"a":"3","b":"v"}|{"a":"3","b":"w"}|`, `2|{"a":"1","b":"x"}|{"a":"1","b":"x"}|`},
		},
		expect: [2]string{"1:x 2:z 3:w", "2:z 3:v"},
	},
	{ // primary key move: detected by the key-move query, ordered replay
		ddl:  "create table %[1]s(id int primary key, v text); insert into %[1]s values (1,'a'),(2,'b')",
		keys: []string{"id"}, cols: [][2]string{{"id", "int4"}, {"v", "text"}},
		raw: [2][]string{
			{`1|{"id":"10","v":"a"}|{"id":"1","v":null}|`},
			{`1|{"id":"20","v":"b"}|{"id":"2","v":null}|`},
		},
		expect: [2]string{"10:a 2:b", "10:a 20:b"},
	},
}

type roundTrips struct{ cold, warm int }

// TestNormalizeRoundTrips counts the network round trips NormalizeRecords makes for one batch
// spanning N tables, cold (fresh connection, nothing prepared) and warm (next batch, same connection).
func TestNormalizeRoundTrips(t *testing.T) {
	ctx := t.Context()
	results := make(map[int]roundTrips)
	sizes := []int{1, 4, 16}
	for _, n := range sizes {
		t.Run(fmt.Sprintf("tables=%d", n), func(t *testing.T) {
			c, err := NewPostgresConnector(ctx, nil, internal.GetCatalogPostgresConfigFromEnv(ctx))
			require.NoError(t, err)
			defer c.Close()
			counter := swapInCountingConn(ctx, t, c)
			require.NoError(t, c.SetupMetadataTables(ctx))

			job := "rt_" + strings.ToLower(common.RandomString(8))
			_, err = c.CreateRawTable(ctx, &protos.CreateRawTableInput{FlowJobName: job})
			require.NoError(t, err)
			_, err = c.conn.Exec(ctx, fmt.Sprintf("insert into %s.%s values ($1, 0, 0, 0)", c.metadataSchema, mirrorJobsTableIdentifier), job)
			require.NoError(t, err)
			_, err = c.conn.Exec(ctx, "create schema "+job)
			require.NoError(t, err)

			names := make([]string, n)
			cases := make([]applyCase, n)
			mapping := make(map[string]*protos.TableSchema, n)
			for i := range n {
				kind := roundTripKinds[i%len(roundTripKinds)]
				names[i] = fmt.Sprintf("%s.t%d", job, i)
				_, err := c.conn.Exec(ctx, fmt.Sprintf(kind.ddl, names[i]))
				require.NoError(t, err)
				cases[i] = applyCase{table: names[i], keys: kind.keys, cols: kind.cols, full: kind.full}
				mapping[names[i]] = applySchema(cases[i])
			}

			ts := 0
			for batch := range 2 {
				batchID := int64(batch + 1)
				for i := range n {
					for _, r := range roundTripKinds[i%len(roundTripKinds)].raw[batch] {
						ts++
						f := strings.SplitN(r, "|", 4)
						_, err := c.conn.Exec(ctx, fmt.Sprintf(
							`insert into %s.%s values (gen_random_uuid(), $1, $2, $3, $4::text::int, $5, $6, $7)`,
							c.metadataSchema, getRawTableIdentifier(job)), ts, names[i], f[1], f[0], f[2], batchID, f[3])
						require.NoError(t, err)
					}
				}

				counter.start()
				_, err = c.NormalizeRecords(ctx, &model.NormalizeRecordsRequest{
					FlowJobName: job, SyncBatchID: batchID, TableNameSchemaMapping: mapping,
				})
				trips, stmts := counter.stop()
				require.NoError(t, err)
				label := [2]string{"cold", "warm"}[batch]
				t.Logf("tables=%d %s: %d round trips", n, label, trips)
				if n <= len(roundTripKinds) {
					t.Logf("tables=%d %s statements:\n%s", n, label, strings.Join(stmts, "\n"))
				}
				r := results[n]
				if batch == 0 {
					r.cold = trips
				} else {
					r.warm = trips
				}
				results[n] = r

				for i, ac := range cases {
					cols := make([]string, 0, len(ac.cols))
					for _, col := range ac.cols {
						cols = append(cols, fmt.Sprintf("coalesce(%s::text, '')", col[0]))
					}
					row := strings.Join(cols, "||':'||")
					var got string
					require.NoError(t, c.conn.QueryRow(ctx, fmt.Sprintf("select coalesce(string_agg(%s, ' ' order by %s), '') from %s",
						row, row, ac.table)).Scan(&got))
					assert.Equal(t, roundTripKinds[i%len(roundTripKinds)].expect[batch], got, "%s after batch %d", ac.table, batchID)
				}
			}
		})
	}

	for _, n := range sizes {
		t.Logf("round trips: tables=%2d cold=%3d warm=%3d", n, results[n].cold, results[n].warm)
	}
	last := sizes[len(sizes)-1]
	assert.Equal(t, results[1].cold, results[last].cold, "cold round trips should not depend on the number of tables")
	assert.Equal(t, results[1].warm, results[last].warm, "warm round trips should not depend on the number of tables")
}
