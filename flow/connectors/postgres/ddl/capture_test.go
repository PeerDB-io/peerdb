//go:build tilt

package ddl

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// testDatabase creates a database of its own, because event triggers apply to a whole database
// and must not see DDL from tests running in parallel. It returns a superuser connection to it,
// a function that connects to it as another user, and a function that creates a login role that
// is not a superuser and may create schemas in it, named prefix plus a random suffix. The roles
// are dropped after the database.
func testDatabase(t *testing.T) (*pgx.Conn, func(user, password string) *pgx.Conn, func(prefix string) string) {
	t.Helper()
	ctx := t.Context()
	cfg := internal.GetAncillaryPostgresConfigFromEnv()
	connect := func(user, password, database string) (*pgx.Conn, error) {
		connCfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%d dbname=%s", cfg.Host, cfg.Port, database))
		if err != nil {
			return nil, err
		}
		connCfg.User, connCfg.Password = user, password
		return pgx.ConnectConfig(ctx, connCfg)
	}
	base, err := connect(cfg.User, cfg.Password, cfg.Database)
	require.NoError(t, err)
	dbName := "ddlcap_" + strings.ToLower(common.RandomString(8))
	_, err = base.Exec(ctx, "CREATE DATABASE "+dbName)
	require.NoError(t, err)
	var opened []*pgx.Conn
	var roles []string
	t.Cleanup(func() {
		ctx := context.WithoutCancel(ctx)
		for _, conn := range opened {
			_ = conn.Close(ctx)
		}
		_, err := base.Exec(ctx, "DROP DATABASE "+dbName+" WITH (FORCE)")
		require.NoError(t, err)
		for _, role := range roles {
			_, err := base.Exec(ctx, "DROP ROLE "+common.QuoteIdentifier(role))
			require.NoError(t, err)
		}
		_ = base.Close(ctx)
	})
	open := func(user, password string) *pgx.Conn {
		conn, err := connect(user, password, dbName)
		require.NoError(t, err)
		opened = append(opened, conn)
		return conn
	}
	newRole := func(prefix string) string {
		role := prefix + strings.ToLower(common.RandomString(8))
		_, err := base.Exec(ctx, fmt.Sprintf(`CREATE ROLE %[1]s LOGIN PASSWORD 'ddlcap';
			GRANT CREATE ON DATABASE %[2]s TO %[1]s`, common.QuoteIdentifier(role), dbName))
		require.NoError(t, err)
		roles = append(roles, role)
		return role
	}
	return open(cfg.User, cfg.Password), open, newRole
}

// runPsql runs psql with args on conn's database, as conn's user, from a directory that holds
// the capture script as ScriptFile, the way an operator runs InstallCommand.
func runPsql(t *testing.T, conn *pgx.Conn, args []string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ScriptFile), []byte(Script), 0o600))
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...) //nolint:gosec // the command InstallCommand gives operators
	cmd.Dir = dir
	cfg := conn.Config()
	cmd.Env = append(os.Environ(), "PGHOST="+cfg.Host, "PGPORT="+strconv.Itoa(int(cfg.Port)), "PGUSER="+cfg.User,
		"PGPASSWORD="+cfg.Password, "PGDATABASE="+cfg.Database)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// installCapture installs DDL capture for role with InstallCommand, as conn's (super)user.
func installCapture(t *testing.T, conn *pgx.Conn, role string) {
	t.Helper()
	out, err := runPsql(t, conn, InstallCommand(role))
	require.NoError(t, err, out)
}

// watchPayloads creates a logical replication slot on conn's database, and returns a function
// that returns the payloads of the DDL messages capture emitted since it was last called.
func watchPayloads(t *testing.T, conn *pgx.Conn) func() []string {
	t.Helper()
	ctx := t.Context()
	slot := conn.Config().Database
	_, err := conn.Exec(ctx, `SELECT pg_create_logical_replication_slot($1, 'test_decoding')`, slot)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := conn.Exec(context.WithoutCancel(ctx), `SELECT pg_drop_replication_slot($1)`, slot)
		require.NoError(t, err)
	})
	return func() []string {
		t.Helper()
		rows, err := conn.Query(ctx, `SELECT substring(data FROM 'content:(.*)$')
			FROM pg_logical_slot_get_changes($1, NULL, NULL)
			WHERE data LIKE 'message: transactional: 1 prefix: '||$2||',%'`, slot, MessagePrefix)
		require.NoError(t, err)
		payloads, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return payloads
	}
}

// watchCapture is watchPayloads, decoding the messages.
func watchCapture(t *testing.T, conn *pgx.Conn) func() []*Message {
	t.Helper()
	next := watchPayloads(t, conn)
	return func() []*Message {
		t.Helper()
		payloads := next()
		msgs := make([]*Message, 0, len(payloads))
		for _, payload := range payloads {
			msg, err := DecodePayload([]byte(payload))
			require.NoError(t, err, payload)
			msgs = append(msgs, msg)
		}
		return msgs
	}
}

// replica replays the DDL captured on a source database on a destination database, as pull and
// normalize do: each message is completed like Decode completes it, given its before state from
// the stored states, planned, and applied in a transaction of its own.
type replica struct {
	src, dst *pgx.Conn
	next     func() []string
	states   objectStates
	targets  map[OID]Target
	relIDs   []uint32
}

// newReplica creates the source and destination databases, with capture installed on the source,
// and returns a function that creates roles as testDatabase does.
func newReplica(t *testing.T) (*replica, func(prefix string) string) {
	t.Helper()
	src, _, newRole := testDatabase(t)
	dst, _, _ := testDatabase(t)
	installCapture(t, src, src.Config().User)
	return &replica{src: src, dst: dst, states: make(objectStates), targets: make(map[OID]Target)}, newRole
}

// setup runs sql on both databases, as the schema dump gives the destination the source's schema.
func (r *replica) setup(t *testing.T, sql string) {
	t.Helper()
	mustExec(t, r.src, sql)
	mustExec(t, r.dst, sql)
}

// start mirrors tables to tables of the same name, from their baseline.
func (r *replica) start(t *testing.T, tables ...string) {
	t.Helper()
	r.next = watchPayloads(t, r.src)
	for _, table := range tables {
		qt, err := common.ParseTableIdentifier(table)
		require.NoError(t, err)
		oid := relOID(t, r.src, qt.String())
		r.targets[oid] = Target{Destination: *qt}
		r.relIDs = append(r.relIDs, uint32(oid))
	}
	require.NoError(t, TrackTables(t.Context(), r.src, tables))
	r.apply(t)
}

// replay runs sql on the source and applies the DDL it captured to the destination, returning
// the plans.
func (r *replica) replay(t *testing.T, sql string) []Plan {
	t.Helper()
	mustExec(t, r.src, sql)
	return r.apply(t)
}

func (r *replica) apply(t *testing.T) []Plan {
	t.Helper()
	ctx := t.Context()
	c := &Applier{logger: log.NewStructuredLogger(slog.Default())}
	payloads := r.next()
	plans := make([]Plan, 0, len(payloads))
	for _, payload := range payloads {
		decoded, err := Decode(ctx, r.src, []byte(payload), r.relIDs)
		require.NoError(t, err)
		msg, err := DecodePayload(decoded.Payload)
		require.NoError(t, err)
		_, err = prepareMessage(msg, r.states)
		require.NoError(t, err)
		plan, err := PlanMessage(msg, r.targets)
		require.NoError(t, err)
		require.Empty(t, plan.Notices)
		tx, err := r.dst.Begin(ctx)
		require.NoError(t, err)
		for _, st := range plan.Statements {
			_, notice, err := c.applyDDLStatement(ctx, tx, st)
			require.NoError(t, err, st.SQL)
			require.Nil(t, notice, st.SQL)
		}
		require.NoError(t, tx.Commit(ctx))
		plans = append(plans, plan)
	}
	return plans
}

func relOID(t *testing.T, conn *pgx.Conn, name string) OID {
	t.Helper()
	var oid uint32
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT $1::regclass::oid`, name).Scan(&oid))
	return OID(oid)
}

func typeOID(t *testing.T, conn *pgx.Conn, name string) OID {
	t.Helper()
	var oid uint32
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT $1::regtype::oid`, name).Scan(&oid))
	return OID(oid)
}

func mustExec(t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	_, err := conn.Exec(t.Context(), sql)
	require.NoError(t, err, sql)
}

// tableNames lists the relations a message describes, by name, "-" for a dropped one.
func tableNames(msg *Message) []string {
	names := make([]string, 0, len(msg.Tables))
	for _, tc := range msg.Tables {
		if tc.Post == nil {
			names = append(names, "-")
		} else {
			names = append(names, tc.Post.Name)
		}
	}
	return names
}

// The script is static: psql quotes the role, so a role name that would end a comment, a string
// or a dollar quote only names the role the grants go to.
func TestCaptureInstallCommand(t *testing.T) {
	ctx := t.Context()
	conn, open, newRole := testDatabase(t)
	role := newRole("We\"ird $$;COMMIT;CREATE ROLE x SUPERUSER;-- ") // Postgres 19 rejects newlines in role names
	other := newRole("ddlcap_other_")
	countRoles := func() int {
		var n int
		require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM pg_roles`).Scan(&n))
		return n
	}
	roles := countRoles()

	// without the role, nothing is installed
	args := InstallCommand(role)
	i := slices.Index(args, "role="+role)
	out, err := runPsql(t, conn, slices.Delete(slices.Clone(args), i-1, i+1))
	require.Error(t, err)
	require.Contains(t, out, `syntax error at or near ":"`)
	var installed bool
	require.NoError(t, conn.QueryRow(ctx, `SELECT to_regnamespace('_peerdb_ddl') IS NOT NULL`).Scan(&installed))
	require.False(t, installed)

	installCapture(t, conn, role)
	installCapture(t, conn, role) // running it again is how an installation is upgraded
	require.Equal(t, roles, countRoles())
	var version int
	require.NoError(t, conn.QueryRow(ctx, `SELECT _peerdb_ddl.capture_version()`).Scan(&version))
	require.Equal(t, Version, version)
	// the grants went to role, and to no other: without USAGE on the schema, no function in it
	// can be called
	for _, r := range []string{role, other} {
		var usage, baseline, emit bool
		require.NoError(t, conn.QueryRow(ctx, `SELECT has_schema_privilege($1, '_peerdb_ddl', 'USAGE'),
			has_function_privilege($1, '_peerdb_ddl.baseline(oid[])', 'EXECUTE'),
			has_function_privilege($1, '_peerdb_ddl.emit(jsonb)', 'EXECUTE')`, r).Scan(&usage, &baseline, &emit))
		require.Equal(t, r == role, usage, r)
		require.True(t, baseline, r)
		require.False(t, emit, r)
	}
	_, err = open(role, "ddlcap").Exec(ctx, `SELECT _peerdb_ddl.capture_version()`)
	require.NoError(t, err)
	_, err = open(other, "ddlcap").Exec(ctx, `SELECT _peerdb_ddl.capture_version()`)
	require.ErrorContains(t, err, "permission denied for schema _peerdb_ddl")
}

// DDL on a partitioned or inheritance parent describes the parent only. Its children list is
// what changes when partitions are attached, detached, created or dropped, and it carries the
// rewrite reasons of the children the statement rewrote.
func TestCapturePartitions(t *testing.T) {
	ctx := t.Context()
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	for _, sql := range []string{
		`CREATE SCHEMA "App"`,
		`CREATE TABLE "App"."Parent" (id int, b int) PARTITION BY RANGE (id)`,
		`CREATE TABLE "App"."P1" PARTITION OF "App"."Parent" FOR VALUES FROM (0) TO (10)`,
		`CREATE TABLE "App"."P2" PARTITION OF "App"."Parent" FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (id)`,
		`CREATE TABLE "App"."P2a" PARTITION OF "App"."P2" FOR VALUES FROM (10) TO (15)`,
		`CREATE TABLE "App"."Loose" (id int, b bigint, z int)`,
		`INSERT INTO "App"."Parent" VALUES (1, 1), (11, 1)`,
		`CREATE TABLE "App"."Ip" (id int)`,
		`CREATE TABLE "App"."Ic" () INHERITS ("App"."Ip")`,
		`CREATE TYPE "App"."Ct" AS (x int)`,
		`CREATE TABLE "App"."Typed" OF "App"."Ct"`,
	} {
		mustExec(t, conn, sql)
	}
	parent, p1, p2, p2a, loose := relOID(t, conn, `"App"."Parent"`), relOID(t, conn, `"App"."P1"`),
		relOID(t, conn, `"App"."P2"`), relOID(t, conn, `"App"."P2a"`), relOID(t, conn, `"App"."Loose"`)
	child1 := ChildRef{OID: p1, Schema: "App", Name: "P1", Bound: ptr("FOR VALUES FROM (0) TO (10)")}
	child2 := ChildRef{OID: p2, Schema: "App", Name: "P2", Bound: ptr("FOR VALUES FROM (10) TO (20)")}
	childLoose := ChildRef{OID: loose, Schema: "App", Name: "Loose", Bound: ptr("FOR VALUES FROM (20) TO (30)")}
	next := watchCapture(t, conn)

	// one ALTER message for the parent, with its children listed
	parentMessage := func(sql string, children ...ChildRef) *TableChange {
		t.Helper()
		mustExec(t, conn, sql)
		msgs := next()
		require.Len(t, msgs, 1, sql)
		require.Equal(t, []string{"Parent"}, tableNames(msgs[0]), sql)
		require.Equal(t, children, msgs[0].Tables[0].Post.Children, sql)
		return &msgs[0].Tables[0]
	}
	tc := parentMessage(`ALTER TABLE "App"."Parent" ADD COLUMN z int`, child1, child2)
	require.Nil(t, tc.Rewritten)
	require.Equal(t, "z", tc.Post.Columns[2].Name)
	require.False(t, tc.Post.Columns[2].Inherited)
	tc = parentMessage(`ALTER TABLE "App"."Parent" ALTER COLUMN b TYPE bigint`, child1, child2)
	require.Equal(t, ptr(RewriteColumnRewrite), tc.Rewritten, "the partitions' rewrites")
	parentMessage(`ALTER TABLE "App"."Parent" ATTACH PARTITION "App"."Loose" FOR VALUES FROM (20) TO (30)`,
		child1, child2, childLoose)
	parentMessage(`ALTER TABLE "App"."Parent" DETACH PARTITION "App"."P1"`, child2, childLoose)
	parentMessage(`ALTER TABLE "App"."Parent" DETACH PARTITION "App"."Loose" CONCURRENTLY`, child2)

	// a new partition names its parent
	mustExec(t, conn, `CREATE TABLE "App"."P3" PARTITION OF "App"."Parent" FOR VALUES FROM (30) TO (40)`)
	msgs := next()
	require.Len(t, msgs, 1)
	require.Equal(t, []string{"P3"}, tableNames(msgs[0]))
	p3 := msgs[0].Tables[0].Post
	require.Equal(t, []RelRef{{OID: parent, Schema: "App", Name: "Parent", QName: `"App"."Parent"`}}, p3.Parents)
	require.Equal(t, ptr("FOR VALUES FROM (30) TO (40)"), p3.PartitionBound)
	for _, c := range p3.Columns {
		require.True(t, c.Inherited, c.Name)
		require.False(t, c.IsLocal, c.Name)
	}

	// CREATE INDEX on the parent creates the partitions' indexes, which are not described
	mustExec(t, conn, `CREATE INDEX "Parent_b" ON "App"."Parent" (b)`)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, ScopeIndex, msgs[0].Scope)
	require.Equal(t, []string{"Parent"}, tableNames(msgs[0]))

	// a dropped partition is described as dropped
	mustExec(t, conn, `DROP TABLE "App"."P3"`)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, "sql_drop", msgs[0].Event)
	require.Equal(t, []TableChange{{OID: p3.OID}}, msgs[0].Tables)

	// inheritance parents list their children too, without bounds
	mustExec(t, conn, `ALTER TABLE "App"."Ip" ADD COLUMN c int`)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, []string{"Ip"}, tableNames(msgs[0]))
	require.Equal(t, []ChildRef{{OID: relOID(t, conn, `"App"."Ic"`), Schema: "App", Name: "Ic"}},
		msgs[0].Tables[0].Post.Children)

	// ALTER TYPE ... CASCADE changes the typed tables of the type, which the command does not report
	mustExec(t, conn, `ALTER TYPE "App"."Ct" ADD ATTRIBUTE y int CASCADE`)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, []string{"Typed"}, tableNames(msgs[0]))
	typed := msgs[0].Tables[0].Post
	ct := typeOID(t, conn, `"App"."Ct"`)
	require.Equal(t, &ct, typed.OfType)
	require.Equal(t, []string{"x", "y"}, []string{typed.Columns[0].Name, typed.Columns[1].Name})
	require.Len(t, msgs[0].Types, 1)
	require.Equal(t, ct, msgs[0].Types[0].OID)
	ctArray := typeOID(t, conn, `"App"."Ct"[]`)
	require.Equal(t, ctArray, msgs[0].Types[0].Post.ArrayOID)

	// the baseline describes the partitions of the tables it is given, at any depth
	_, err := conn.Exec(ctx, `SELECT _peerdb_ddl.baseline(ARRAY[$1::oid])`, uint32(parent))
	require.NoError(t, err)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, "baseline", msgs[0].Event)
	require.Equal(t, []OID{parent, p2, p2a}, []OID{msgs[0].Tables[0].OID, msgs[0].Tables[1].OID, msgs[0].Tables[2].OID})
	require.Len(t, msgs[0].Tables, 3)
}

// Values, defaults and bounds are written in the same text form whatever the session that ran
// the DDL set, and the missing value of a column added with a fast default is the text a
// destination can cast back.
func TestCaptureValueText(t *testing.T) {
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	mustExec(t, conn, `CREATE SCHEMA "App"; CREATE TYPE "App"."Pair" AS (x int, "Y" text);
		CREATE TABLE "App"."Vals" (id int); INSERT INTO "App"."Vals" VALUES (1)`)
	next := watchCapture(t, conn)
	mustExec(t, conn, `SET DateStyle = 'SQL, DMY'; SET IntervalStyle = 'sql_standard'; SET bytea_output = 'escape';
		SET TimeZone = 'Asia/Kolkata'; SET extra_float_digits = 0`)
	mustExec(t, conn, `ALTER TABLE "App"."Vals" ADD COLUMN ts timestamptz DEFAULT '2020-03-04 00:00:00+00',
		ADD COLUMN dt date DEFAULT '2020-03-04', ADD COLUMN iv interval DEFAULT '-1 day -2 hours',
		ADD COLUMN ia int[] DEFAULT '{1,NULL}', ADD COLUMN ta text[] DEFAULT '{"a,b","c\"d",NULL}',
		ADD COLUMN ba bytea DEFAULT '\x00ff', ADD COLUMN fl float8 DEFAULT 0.1, ADD COLUMN "Co" "App"."Pair" DEFAULT '(1,"a b")'`)
	mustExec(t, conn, `RESET ALL`)
	msgs := next()
	require.Len(t, msgs, 1)
	got := make(map[string][2]*string)
	for _, c := range msgs[0].Tables[0].Post.Columns {
		got[c.Name] = [2]*string{c.MissingValue, c.Default}
	}
	require.Equal(t, map[string][2]*string{
		"id": {nil, nil},
		"ts": {ptr("2020-03-04 00:00:00+00"), ptr("'2020-03-04 00:00:00+00'::timestamp with time zone")},
		"dt": {ptr("2020-03-04"), ptr("'2020-03-04'::date")},
		"iv": {ptr("-1 days -02:00:00"), ptr("'-1 days -02:00:00'::interval")},
		"ia": {ptr("{1,NULL}"), ptr("'{1,NULL}'::integer[]")},
		"ta": {ptr(`{"a,b","c\"d",NULL}`), ptr(`'{"a,b","c\"d",NULL}'::text[]`)},
		"ba": {ptr(`\x00ff`), ptr(`'\x00ff'::bytea`)},
		"fl": {ptr("0.1"), ptr("0.1")},
		"Co": {ptr(`(1,"a b")`), ptr(`'(1,"a b")'::"App"."Pair"`)},
	}, got)
}

// A default that reads the clock, the session or a sequence is not immutable, built-in functions
// included, which pg_depend does not record.
func TestCaptureDefaultImmutable(t *testing.T) {
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	mustExec(t, conn, `CREATE SCHEMA "App"; CREATE SEQUENCE "App"."Seq";
		CREATE FUNCTION "App"."Same"(int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT $1';
		CREATE FUNCTION "App"."Later"() RETURNS timestamptz VOLATILE LANGUAGE sql AS 'SELECT now()';
		CREATE TABLE "App"."Defs" (id int)`)
	next := watchCapture(t, conn)
	mustExec(t, conn, `ALTER TABLE "App"."Defs" ADD COLUMN clock timestamptz DEFAULT clock_timestamp(),
		ADD COLUMN "Now" timestamptz DEFAULT now(), ADD COLUMN cur timestamptz DEFAULT CURRENT_TIMESTAMP,
		ADD COLUMN usr text DEFAULT current_user, ADD COLUMN seq bigint DEFAULT nextval('"App"."Seq"'),
		ADD COLUMN uuid uuid DEFAULT gen_random_uuid(), ADD COLUMN later timestamptz DEFAULT "App"."Later"(),
		ADD COLUMN zero int DEFAULT 0, ADD COLUMN txt text DEFAULT 'x', ADD COLUMN same int DEFAULT "App"."Same"(1),
		ADD COLUMN sum int DEFAULT abs(-1) + 1`)
	msgs := next()
	require.Len(t, msgs, 1)
	got := make(map[string]bool)
	for _, c := range msgs[0].Tables[0].Post.Columns {
		got[c.Name] = c.DefaultImmutable
	}
	require.Equal(t, map[string]bool{
		"id": true, "clock": false, "Now": false, "cur": false, "usr": false, "seq": false, "uuid": false,
		"later": false, "zero": true, "txt": true, "same": true, "sum": true,
	}, got)
}

// An extension's own objects are not the user's: creating one captures only the CREATE
// EXTENSION, and dropping one captures the user objects the cascade drops, not its members.
func TestCaptureExtensions(t *testing.T) {
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	mustExec(t, conn, `CREATE SCHEMA "App"`)
	next := watchCapture(t, conn)

	mustExec(t, conn, `CREATE EXTENSION hstore`)
	msgs := next()
	require.Len(t, msgs, 1)
	require.Equal(t, []string{"ddl_command_end", "CREATE EXTENSION"}, []string{msgs[0].Event, msgs[0].Tag})

	mustExec(t, conn, `CREATE TABLE "App"."Hx" (id int, h hstore, k int);
		CREATE FUNCTION "App"."Uf"(hstore) RETURNS int LANGUAGE sql AS 'SELECT 1'`)
	require.Len(t, next(), 2)
	mustExec(t, conn, `DROP EXTENSION hstore CASCADE`)
	msgs = next()
	require.Len(t, msgs, 1)
	dropped := make([]string, 0, len(msgs[0].Dropped))
	for _, d := range msgs[0].Dropped {
		dropped = append(dropped, d.ObjectType+" "+d.Identity)
	}
	require.Equal(t, []string{`table column "App"."Hx".h`, `function "App"."Uf"(public.hstore)`}, dropped)
	require.Equal(t, []string{"Hx"}, tableNames(msgs[0]))
	require.Len(t, msgs[0].Tables[0].Post.Columns, 2)
	require.Empty(t, msgs[0].Types)
}

// A composite type that loses an attribute, or a domain that loses a constraint, to a cascade is
// described again.
func TestCaptureCascadedTypes(t *testing.T) {
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	mustExec(t, conn, `CREATE SCHEMA "App"; CREATE TYPE "App"."E1" AS ENUM ('a');
		CREATE TYPE "App"."C2" AS (x int, y "App"."E1");
		CREATE FUNCTION "App".pos(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT $1 > 0';
		CREATE DOMAIN "App"."Dd" AS int CONSTRAINT "Pos" CHECK ("App".pos(VALUE)) CONSTRAINT "Small" CHECK (VALUE < 10)`)
	c2, dd := typeOID(t, conn, `"App"."C2"`), typeOID(t, conn, `"App"."Dd"`)
	next := watchCapture(t, conn)
	described := func(msg *Message) map[OID]*TypeState {
		states := make(map[OID]*TypeState)
		for _, tc := range msg.Types {
			states[tc.OID] = tc.Post
		}
		return states
	}

	mustExec(t, conn, `DROP TYPE "App"."E1" CASCADE`)
	msgs := next()
	require.Len(t, msgs, 1)
	states := described(msgs[0])
	require.Len(t, states, 3, "C2, and E1 and its array type dropped")
	require.Equal(t, []TypeAttribute{{Name: "x", Type: "integer", TypeOID: 23, Attnum: 1}}, states[c2].Attributes)

	mustExec(t, conn, `DROP FUNCTION "App".pos(int) CASCADE`)
	msgs = next()
	require.Len(t, msgs, 1)
	states = described(msgs[0])
	require.Len(t, states, 1)
	require.Equal(t, []DomainConstraint{{Name: "Small", Def: "CHECK ((VALUE < 10))", Validated: true}}, states[dd].Constraints)
}

// Messages are snapshot messages only in REPEATABLE READ and SERIALIZABLE (Postgres runs READ
// UNCOMMITTED as READ COMMITTED); a statement's sequences are listed once each; DDL run under
// session_replication_role = replica, as PeerDB applies it on a destination, is captured.
func TestCaptureMessageFields(t *testing.T) {
	conn, _, _ := testDatabase(t)
	installCapture(t, conn, conn.Config().User)
	mustExec(t, conn, `CREATE SCHEMA "App"`)
	next := watchCapture(t, conn)

	for level, snapshot := range map[string]bool{
		"READ UNCOMMITTED": false, "READ COMMITTED": false, "REPEATABLE READ": true, "SERIALIZABLE": true,
	} {
		mustExec(t, conn, fmt.Sprintf(`BEGIN ISOLATION LEVEL %s; CREATE TABLE "App"."T" (a int); COMMIT; DROP TABLE "App"."T"`,
			level))
		msgs := next()
		require.Len(t, msgs, 2, level)
		require.Equal(t, snapshot, msgs[0].Snapshot, level)
	}

	mustExec(t, conn, `CREATE TABLE "App"."Sq" (id serial, j int GENERATED ALWAYS AS IDENTITY)`)
	msgs := next()
	require.Len(t, msgs, 1)
	names := make([]string, 0, len(msgs[0].Sequences))
	for _, s := range msgs[0].Sequences {
		names = append(names, s.Name)
	}
	require.Equal(t, []string{"Sq_id_seq", "Sq_j_seq"}, names)

	mustExec(t, conn, `SET session_replication_role = replica; ALTER TABLE "App"."Sq" ADD COLUMN r int;
		RESET session_replication_role`)
	msgs = next()
	require.Len(t, msgs, 1)
	require.Equal(t, []string{"Sq"}, tableNames(msgs[0]))
	require.Equal(t, "r", msgs[0].Tables[0].Post.Columns[2].Name)
}

// REVOKE ... CASCADE on the source also removes the grants the revoked role made; the destination
// revokes them the same way, and ends with the source's privileges.
func TestReplayRevokeCascade(t *testing.T) {
	r, newRole := newReplica(t)
	roleA, roleB := newRole("ddl_grant_a_"), newRole("ddl_grant_b_")
	r.setup(t, fmt.Sprintf(`CREATE SCHEMA "App"; CREATE TABLE "App"."T" (id int);
		GRANT USAGE ON SCHEMA "App" TO %[1]s;
		GRANT SELECT ON "App"."T" TO %[1]s WITH GRANT OPTION;
		SET ROLE %[1]s; GRANT SELECT ON "App"."T" TO %[2]s; RESET ROLE`, roleA, roleB))
	r.start(t, `App.T`)
	plans := r.replay(t, fmt.Sprintf(`REVOKE SELECT ON "App"."T" FROM %s CASCADE`, roleA))
	require.Len(t, plans, 1)
	require.Equal(t, []string{
		fmt.Sprintf(`REVOKE SELECT ON TABLE "App"."T" FROM %s CASCADE`, common.QuoteIdentifier(roleA)),
		`REVOKE SELECT ON TABLE "App"."T" FROM ` + common.QuoteIdentifier(roleB),
	}, sqls(plans[0]))
	acl := func(conn *pgx.Conn, column string) []string {
		var items []string
		require.NoError(t, conn.QueryRow(t.Context(),
			`SELECT `+column+`::text[] FROM pg_class WHERE oid = '"App"."T"'::regclass`).Scan(&items))
		return items
	}
	// acldefault rather than a literal: PG17 added the MAINTAIN privilege to the owner's default.
	require.Equal(t, acl(r.dst, "acldefault('r', relowner)"), acl(r.dst, "relacl"))
	require.Equal(t, acl(r.src, "relacl"), acl(r.dst, "relacl"))
}

// A column renamed in a view that another view reads is renamed in place on the destination:
// recreating the view would fail on the view that depends on it.
func TestReplayViewColumnRename(t *testing.T) {
	r, _ := newReplica(t)
	r.setup(t, `CREATE SCHEMA "App"; CREATE TABLE "App"."T" (id int, b int)`)
	r.start(t, `App.T`)
	r.replay(t, `CREATE VIEW "App"."Base" AS SELECT id, b FROM "App"."T"`)
	r.replay(t, `CREATE VIEW "App"."Dependent" AS SELECT id FROM "App"."Base"`)
	r.replay(t, `CREATE MATERIALIZED VIEW "App"."Counts" AS SELECT count(*) AS n FROM "App"."Base"`)
	r.replay(t, `CREATE VIEW "App"."CountsView" AS SELECT n FROM "App"."Counts"`)
	plans := r.replay(t, `ALTER VIEW "App"."Base" RENAME COLUMN id TO "Renamed"`)
	require.Len(t, plans, 1)
	require.Equal(t, `ALTER VIEW "App"."Base" RENAME COLUMN "id" TO "Renamed"`, plans[0].Statements[0].SQL)
	plans = r.replay(t, `ALTER MATERIALIZED VIEW "App"."Counts" RENAME COLUMN n TO "Total"`)
	require.Len(t, plans, 1)
	require.Equal(t, []string{`ALTER MATERIALIZED VIEW "App"."Counts" RENAME COLUMN "n" TO "Total"`}, sqls(plans[0]))

	def := func(conn *pgx.Conn, view string) string {
		var d string
		require.NoError(t, conn.QueryRow(t.Context(), `SELECT pg_get_viewdef($1::regclass)`, view).Scan(&d))
		return d
	}
	for _, view := range []string{`"App"."Base"`, `"App"."Dependent"`, `"App"."Counts"`, `"App"."CountsView"`} {
		require.Equal(t, def(r.src, view), def(r.dst, view), view)
	}
	require.Equal(t, " SELECT \"Renamed\" AS id\n   FROM \"App\".\"Base\";", def(r.dst, `"App"."Dependent"`))
}

// Only the functions replicated relations depend on are replaced and dropped on the destination:
// it can have an unrelated function of the same signature.
func TestReplayStandaloneFunctions(t *testing.T) {
	r, _ := newReplica(t)
	r.setup(t, `CREATE SCHEMA "App";
		CREATE FUNCTION "App".used() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1';
		CREATE TABLE "App"."T" (id int DEFAULT "App".used())`)
	mustExec(t, r.src, `CREATE FUNCTION "App".helper() RETURNS text LANGUAGE sql AS $$SELECT 'source'$$`)
	mustExec(t, r.dst, `CREATE FUNCTION "App".helper() RETURNS text LANGUAGE sql AS $$SELECT 'destination'$$`)
	r.start(t, `App.T`)
	call := func(f string) string {
		var out string
		require.NoError(t, r.dst.QueryRow(t.Context(), `SELECT "App".`+f+`()::text`).Scan(&out))
		return out
	}

	r.replay(t, `CREATE OR REPLACE FUNCTION "App".helper() RETURNS text LANGUAGE sql AS $$SELECT 'replaced'$$`)
	require.Equal(t, "destination", call("helper"))
	r.replay(t, `DROP FUNCTION "App".helper()`)
	require.Equal(t, "destination", call("helper"))

	r.replay(t, `CREATE OR REPLACE FUNCTION "App".used() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 2'`)
	require.Equal(t, "2", call("used"))
	r.replay(t, `DROP FUNCTION "App".used() CASCADE`)
	var exists bool
	require.NoError(t, r.dst.QueryRow(t.Context(), `SELECT to_regprocedure('"App".used()') IS NOT NULL`).Scan(&exists))
	require.False(t, exists)
}

// A sequence a mirrored table's default uses is renamed and moved on the destination, and later
// changes apply to it under its new name; a sequence no replicated relation uses is left alone.
func TestReplaySequenceRename(t *testing.T) {
	r, _ := newReplica(t)
	r.setup(t, `CREATE SCHEMA "App"; CREATE SCHEMA "Elsewhere"; CREATE SEQUENCE "App".s; CREATE SEQUENCE "App".unused;
		CREATE TABLE "App"."T" (id bigint DEFAULT nextval('"App".s'))`)
	r.start(t, `App.T`)
	r.replay(t, `ALTER SEQUENCE "App".s RENAME TO "S_new"`)
	r.replay(t, `ALTER SEQUENCE "App"."S_new" SET SCHEMA "Elsewhere"`)
	r.replay(t, `ALTER SEQUENCE "Elsewhere"."S_new" INCREMENT BY 7`)
	r.replay(t, `ALTER SEQUENCE "App".unused INCREMENT BY 3`)

	increments := func(conn *pgx.Conn) map[string]int64 {
		rows, err := conn.Query(t.Context(), `SELECT schemaname || '.' || sequencename, increment_by FROM pg_sequences
			WHERE schemaname IN ('App', 'Elsewhere')`)
		require.NoError(t, err)
		seqs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct {
			Name      string
			Increment int64
		}])
		require.NoError(t, err)
		out := make(map[string]int64, len(seqs))
		for _, q := range seqs {
			out[q.Name] = q.Increment
		}
		return out
	}
	require.Equal(t, map[string]int64{"Elsewhere.S_new": 7, "App.unused": 1}, increments(r.dst))
	require.Equal(t, map[string]int64{"Elsewhere.S_new": 7, "App.unused": 3}, increments(r.src))
}
