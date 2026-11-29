package ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanTableSettings(t *testing.T) {
	pre := table(col(1, "a", "int"), col(2, "b", "int"))
	pre.Reloptions = []string{"fillfactor=70", "autovacuum_enabled=false"}
	pre.Comment = ptr("old")
	pre.Columns[1].Comment = ptr("b")
	pre.Constraints = []Constraint{{OID: 1, Name: "k", Type: "u", Def: "UNIQUE (a)", Validated: true, IsLocal: true}}
	pre.Indexes = []Index{{OID: 2, Name: "k", Using: ptr("btree (a)"), Valid: true, Unique: true, ConstraintOID: ptr(OID(1))}}
	post := table(col(1, "a", "int"), col(2, "b", "int"))
	post.Reloptions = []string{"fillfactor=80", "toast.autovacuum_enabled=true"}
	post.ReplicaIdentity = "i"
	post.Columns[1].Comment = nil
	post.Constraints = []Constraint{{OID: 1, Name: "k", Type: "u", Def: "UNIQUE (a)", Validated: true, IsLocal: true, Comment: ptr("key")}}
	post.Indexes = []Index{{
		OID: 2, Name: "k", Using: ptr("btree (a)"), Valid: true, Unique: true, ConstraintOID: ptr(OID(1)), ReplicaIdentity: true,
	}}
	plan := planDiff(t, pre, post)
	require.Equal(t, []string{
		`COMMENT ON COLUMN "dst"."T1"."b" IS NULL`,
		`COMMENT ON CONSTRAINT "k" ON "dst"."T1" IS 'key'`,
		`ALTER TABLE "dst"."T1" SET (fillfactor='80', toast.autovacuum_enabled='true')`,
		`ALTER TABLE "dst"."T1" RESET (autovacuum_enabled)`,
		`ALTER TABLE "dst"."T1" REPLICA IDENTITY USING INDEX "k"`,
		`COMMENT ON TABLE "dst"."T1" IS NULL`,
	}, sqls(plan))
}

// comments of new columns, constraints and indexes follow their creation
func TestPlanCommentsOfNewObjects(t *testing.T) {
	post := table(col(1, "id", "bigint"), col(2, "s", "text"))
	post.Columns[1].Comment = ptr("it's")
	post.Constraints = []Constraint{{
		OID: 1, Name: "s_check", Type: "c", Def: "CHECK ((s <> ''::text))", Validated: true,
		IsLocal: true, Comment: ptr("c"),
	}}
	post.Indexes = []Index{{OID: 2, Name: "s_idx", Using: ptr("btree (s)"), Valid: true, Comment: ptr("i")}}
	plan := planDiff(t, table(col(1, "id", "bigint")), post)
	require.Equal(t, []string{
		`ALTER TABLE "dst"."T1" ADD COLUMN "s" text`,
		`ALTER TABLE "dst"."T1" ADD CONSTRAINT "s_check" CHECK ((s <> ''::text))`,
		`CREATE INDEX IF NOT EXISTS "s_idx" ON "dst"."T1" USING btree (s)`,
		`COMMENT ON COLUMN "dst"."T1"."s" IS 'it''s'`,
		`COMMENT ON CONSTRAINT "s_check" ON "dst"."T1" IS 'c'`,
		`COMMENT ON INDEX "dst"."s_idx" IS 'i'`,
	}, sqls(plan))
	for _, st := range plan.Statements[3:] {
		require.NotNil(t, st.OnlyIfExists, st.SQL)
		require.True(t, strings.HasPrefix(st.SQL, "COMMENT ON"))
	}
}
