//go:build tilt

package postgres_postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/e2e"
	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// ddlMirror is a Postgres to Postgres mirror that replicates DDL, from a fresh source database to
// a fresh destination database, for tests that run DDL and DML on the source and require the
// destination to converge to it.
type ddlMirror struct {
	t          *testing.T
	src        *pgx.Conn
	dst        *pgx.Conn
	env        e2e.WorkflowRun
	config     *protos.FlowConnectionConfigs
	srcConnStr string
	schema     string
	flowName   string
	tables     []string
	sessions   []*pgx.Conn
}

// newDDLMirror runs setup on a fresh source (S. stands for the test's schema), mirrors tables to a
// fresh destination with DDL replication on, and waits for the initial load.
func (s PeerFlowE2ETestSuitePG) newDDLMirror(name string, setup []string, tables ...string) *ddlMirror {
	skipIfPgDumpOlderThanServer(s)
	ctx := s.t.Context()
	src, srcPeerName, schema := setupDedicatedPgDumpSource(s.t, s.suffix+"_"+name)
	m := &ddlMirror{t: s.t, src: src, srcConnStr: src.Config().ConnString(), schema: schema, tables: tables}
	for _, stmt := range setup {
		m.exec(stmt)
	}
	e2e.InstallDDLCapture(s.t, src, src.Config().User)

	dstDB := "e2e_ddl_dst_" + name + "_" + s.suffix
	createDatabase(s.t, dstDB)
	dstPeerCfg := internal.GetAncillaryPostgresConfigFromEnv()
	dstPeerCfg.Database = dstDB
	var err error
	m.dst, err = pgx.Connect(ctx, internal.GetPGConnectionString(dstPeerCfg, ""))
	require.NoError(s.t, err)
	s.t.Cleanup(func() { m.dst.Close(context.Background()) })
	dstPeerName := "ddl_dst_" + name + "_" + s.suffix
	e2e.CreatePeer(s.t, &protos.Peer{
		Name: dstPeerName, Type: protos.DBType_POSTGRES,
		Config: &protos.Peer_PostgresConfig{PostgresConfig: dstPeerCfg},
	})

	mappings := make([]*protos.TableMapping, 0, len(tables))
	for _, t := range tables {
		mappings = append(mappings, &protos.TableMapping{
			SourceTableIdentifier: schema + "." + t, DestinationTableIdentifier: schema + "." + t,
		})
	}
	m.flowName = s.attachSuffix("ddl_" + name)
	flowConfig := &protos.FlowConnectionConfigs{
		FlowJobName:        m.flowName,
		SourceName:         srcPeerName,
		DestinationName:    dstPeerName,
		TableMappings:      mappings,
		MaxBatchSize:       100,
		IdleTimeoutSeconds: 2,
		DoInitialSnapshot:  true,
		System:             protos.TypeSystem_PG,
		Env:                map[string]string{"PEERDB_PG_AUTOMATED_SCHEMA_DUMP": "true", "PEERDB_PG_DDL_REPLICATION": "true"},
		SourceConnectorConfig: &protos.FlowConnectionConfigs_PostgresCdcConfig{
			PostgresCdcConfig: &protos.PostgresCdcConfig{ReplicateDdl: true},
		},
	}
	m.config = flowConfig
	m.env = e2e.ExecutePeerflow(s.t, e2e.NewTemporalClient(s.t), flowConfig)
	e2e.SetupCDCFlowStatusQuery(s.t, m.env, flowConfig)
	e2e.EnvWaitFor(s.t, m.env, 3*time.Minute, "initial load", func() bool {
		_, _, ok := m.compare(ctx)
		return ok
	})
	return m
}

func (m *ddlMirror) q(sql string) string {
	return strings.ReplaceAll(sql, "S.", m.schema+".")
}

// exec runs one query string on the source, as a migration tool would send it.
func (m *ddlMirror) exec(sql string) {
	m.t.Helper()
	_, err := m.src.Exec(m.t.Context(), m.q(sql))
	require.NoError(m.t, err, m.q(sql))
}

// ddlStep is a query string run by one of several source sessions.
type ddlStep struct {
	sql     string
	session int
}

// run runs steps in order, each on its session, to interleave transactions deterministically.
func (m *ddlMirror) run(steps ...ddlStep) {
	m.t.Helper()
	ctx := m.t.Context()
	for _, step := range steps {
		for len(m.sessions) <= step.session {
			conn, err := pgx.Connect(ctx, m.srcConnStr)
			require.NoError(m.t, err)
			m.t.Cleanup(func() { conn.Close(context.Background()) })
			_, err = conn.Exec(ctx, "SET lock_timeout = '10s'")
			require.NoError(m.t, err)
			m.sessions = append(m.sessions, conn)
		}
		_, err := m.sessions[step.session].Exec(ctx, m.q(step.sql))
		require.NoError(m.t, err, "session %d: %s", step.session, m.q(step.sql))
	}
}

// compare describes the schema on both sides, and reports whether schema and rows are equal.
func (m *ddlMirror) compare(ctx context.Context) (string, string, bool) {
	src, err := describeSchema(ctx, m.src, m.schema)
	if err != nil {
		return "", "", false
	}
	dst, err := describeSchema(ctx, m.dst, m.schema)
	if err != nil || src != dst {
		return src, dst, false
	}
	for _, table := range m.tables {
		srcRows, err := tableRows(ctx, m.src, common.QualifiedTable{Namespace: m.schema, Table: table})
		if err != nil {
			return src, dst, false
		}
		dstRows, err := tableRows(ctx, m.dst, common.QualifiedTable{Namespace: m.schema, Table: table})
		if err != nil || srcRows != dstRows {
			return src, dst, false
		}
	}
	return src, dst, true
}

// converge waits until the destination's schema and rows equal the source's, requires that DDL
// replication raised no error, and returns the destination's schema description. On failure it
// logs what differs.
func (m *ddlMirror) converge(timeout time.Duration) string {
	m.t.Helper()
	ctx := m.t.Context()
	var src, dst string
	m.t.Cleanup(func() {
		if m.t.Failed() {
			logDescriptionDiff(m.t, src, dst)
		}
	})
	e2e.EnvWaitFor(m.t, m.env, timeout, "destination converges", func() bool {
		var ok bool
		src, dst, ok = m.compare(ctx)
		return ok
	})
	require.Empty(m.t, m.ddlErrors(ctx), "DDL replication errors")
	return dst
}

// stop cancels the mirror.
func (m *ddlMirror) stop() {
	m.env.Cancel(m.t.Context())
	e2e.RequireEnvCanceled(m.t, m.env)
}

// ddlErrors returns the mirror's errors about DDL replication from the catalog.
func (m *ddlMirror) ddlErrors(ctx context.Context) []string {
	pool, err := internal.GetCatalogConnectionPoolFromEnv(ctx)
	require.NoError(m.t, err)
	rows, err := pool.Query(ctx, `SELECT error_message FROM peerdb_stats.flow_errors WHERE flow_name = $1 ORDER BY id`,
		m.flowName)
	require.NoError(m.t, err)
	messages, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(m.t, err)
	return slices.DeleteFunc(messages, func(msg string) bool {
		return !strings.Contains(msg, "DDL replication") && !strings.Contains(msg, "replicated DDL")
	})
}

// describeSchemaSQL lists, one line per item, everything replicated DDL must reproduce in a
// schema: columns, constraints, indexes, triggers, policies, RLS, owners, ACLs, comments, enum labels,
// domains, views, functions, sequences, and partitions and inheritance children. Lines are sorted, so source and destination compare
// as strings.
const describeSchemaSQL = `SELECT COALESCE(string_agg(line, E'\n' ORDER BY line), '') FROM (
  SELECT format('column %s.%s %s notnull=%s default=%s identity=%s generated=%s %s', c.relname, a.attname,
         format_type(a.atttypid, a.atttypmod), a.attnotnull, pg_get_expr(d.adbin, d.adrelid), a.attidentity,
         a.attgenerated, col_description(c.oid, a.attnum)) AS line
  FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
  UNION ALL
  SELECT format('constraint %s.%s %s validated=%s', c.relname, co.conname, pg_get_constraintdef(co.oid), co.convalidated)
  FROM pg_constraint co JOIN pg_class c ON c.oid = co.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND co.contype <> 'n'
  UNION ALL
  SELECT format('index %s', pg_get_indexdef(i.indexrelid))
  FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1
  UNION ALL
  SELECT format('trigger %s enabled=%s', pg_get_triggerdef(t.oid), t.tgenabled)
  FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND NOT t.tgisinternal
  UNION ALL
  SELECT format('policy %s.%s %s %s %s', p.tablename, p.policyname, p.cmd, p.qual, p.with_check)
  FROM pg_policies p WHERE p.schemaname = $1
  UNION ALL
  SELECT format('table %s rls=%s acl=%s comment=%s owner=%s', c.relname, c.relrowsecurity, c.relacl,
                obj_description(c.oid, 'pg_class'), pg_get_userbyid(c.relowner))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
  UNION ALL
  SELECT format('enum %s %s', t.typname, (SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
                                           FROM pg_enum e WHERE e.enumtypid = t.oid))
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typtype = 'e'
  UNION ALL
  SELECT format('domain %s %s notnull=%s %s', t.typname, format_type(t.typbasetype, t.typtypmod), t.typnotnull,
                (SELECT string_agg(pg_get_constraintdef(co.oid), ',' ORDER BY co.conname)
                 FROM pg_constraint co WHERE co.contypid = t.oid))
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typtype = 'd'
  UNION ALL
  SELECT format('view %s %s', c.relname, pg_get_viewdef(c.oid))
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind = 'v'
  UNION ALL
  SELECT format('function %s', pg_get_functiondef(p.oid))
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.prokind IN ('f', 'p')
  UNION ALL
  SELECT format('inherits %s %s %s', c.relname, p.relname, pg_get_expr(c.relpartbound, c.oid))
  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent
  JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1
  UNION ALL
  SELECT format('sequence %s %s increment=%s min=%s max=%s cache=%s cycle=%s', s.sequencename, s.data_type,
                s.increment_by, s.min_value, s.max_value, s.cache_size, s.cycle)
  FROM pg_sequences s WHERE s.schemaname = $1
) s`

func describeSchema(ctx context.Context, conn *pgx.Conn, schema string) (string, error) {
	var description string
	err := conn.QueryRow(ctx, describeSchemaSQL, schema).Scan(&description)
	return description, err
}

// tableRows returns a table's rows as jsonb text ordered by id. jsonb orders object keys itself,
// so the text does not depend on column order and compares as a string.
func tableRows(ctx context.Context, conn *pgx.Conn, table common.QualifiedTable) (string, error) {
	var rows string
	err := conn.QueryRow(ctx,
		fmt.Sprintf("SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY t.id), '[]')::text FROM %s t", table.String())).Scan(&rows)
	return rows, err
}

// logDescriptionDiff logs the lines only one of two schema descriptions has.
func logDescriptionDiff(t *testing.T, src string, dst string) {
	t.Helper()
	srcLines := strings.Split(src, "\n")
	dstLines := strings.Split(dst, "\n")
	for _, l := range srcLines {
		if !slices.Contains(dstLines, l) {
			t.Logf("schema only on source:      %s", l)
		}
	}
	for _, l := range dstLines {
		if !slices.Contains(srcLines, l) {
			t.Logf("schema only on destination: %s", l)
		}
	}
}
