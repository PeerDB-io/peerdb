package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

func TestPlanViews(t *testing.T) {
	targets := map[OID]Target{
		1: {Destination: common.QualifiedTable{Namespace: "app", Table: "t1"}},
		2: {Destination: common.QualifiedTable{Namespace: "elsewhere", Table: "t2"}},
	}
	view := func(oid OID, kind, def string, rels []RelRef, cols ...Column) *TableState {
		return &TableState{
			OID: oid, Schema: "app", Name: "v", QName: "app.v", Relkind: kind, ViewDef: ptr(def), Columns: cols,
			DependsOn: Dependencies{Relations: rels},
		}
	}
	t1 := []RelRef{{OID: 1, Schema: "app", Name: "t1", QName: "app.t1"}, {OID: 3, Schema: "app", Name: "lookup", QName: "app.lookup"}}
	plan := func(tag string, changes ...TableChange) Plan {
		p, err := PlanMessage(&Message{Tag: tag, Tables: changes}, targets)
		require.NoError(t, err)
		return p
	}

	p := plan("CREATE VIEW", TableChange{OID: 9, Post: view(9, "v", " SELECT id\n   FROM app.t1;", t1, col(1, "id", "bigint"))})
	require.Equal(t, []string{"CREATE OR REPLACE VIEW app.v AS SELECT id\n   FROM app.t1"}, sqls(p))
	require.Equal(t, []ObjectRef{{Kind: KindRelation, Name: "app.lookup"}}, p.Statements[0].OnlyIfAllExist)

	pre := view(9, "v", " SELECT id, a FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "text"))
	added := view(9, "v", " SELECT id, a, b FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "text"), col(3, "b", "int"))
	p = plan("CREATE VIEW", TableChange{OID: 9, Pre: pre, Post: added})
	require.Equal(t, []string{"CREATE OR REPLACE VIEW app.v AS SELECT id, a, b FROM app.t1"}, sqls(p))
	retyped := view(9, "v", " SELECT id, a::int FROM app.t1;", t1, col(1, "id", "bigint"), col(2, "a", "integer"))
	retyped.Reloptions = []string{"security_barrier=true"}
	p = plan("CREATE VIEW", TableChange{OID: 9, Pre: pre, Post: retyped})
	require.Equal(t, []string{
		"DROP VIEW IF EXISTS app.v",
		"CREATE VIEW app.v WITH (security_barrier='true') AS SELECT id, a::int FROM app.t1",
	}, sqls(p))

	// a renamed column keeps its attnum: renamed in place, so the views that depend on it stay
	renamed := view(9, "v", " SELECT id AS renamed, a FROM app.t1;", t1, col(1, "renamed", "bigint"), col(2, "a", "text"))
	p = plan("ALTER VIEW", TableChange{OID: 9, Pre: pre, Post: renamed})
	require.Equal(t, []string{
		`ALTER VIEW app.v RENAME COLUMN "id" TO "renamed"`,
		"CREATE OR REPLACE VIEW app.v AS SELECT id AS renamed, a FROM app.t1",
	}, sqls(p))
	require.Equal(t, subRef(KindColumn, "app.v", "id"), p.Statements[0].OnlyIfExists)
	require.Equal(t, subRef(KindColumn, "app.v", "renamed"), p.Statements[0].OnlyIfMissing)
	swapped := view(9, "v", " SELECT id AS a, a AS id FROM app.t1;", t1, col(1, "a", "bigint"), col(2, "id", "text"))
	p = plan("ALTER VIEW", TableChange{OID: 9, Pre: pre, Post: swapped})
	require.Equal(t, []string{
		`ALTER VIEW app.v RENAME COLUMN "id" TO "_peerdb_ddl_rename_0"`,
		`ALTER VIEW app.v RENAME COLUMN "a" TO "_peerdb_ddl_rename_1"`,
		`ALTER VIEW app.v RENAME COLUMN "_peerdb_ddl_rename_0" TO "a"`,
		`ALTER VIEW app.v RENAME COLUMN "_peerdb_ddl_rename_1" TO "id"`,
		"CREATE OR REPLACE VIEW app.v AS SELECT id AS a, a AS id FROM app.t1",
	}, sqls(p))

	mv := view(9, "m", " SELECT count(*) AS n FROM app.t1;", t1)
	p = plan("CREATE MATERIALIZED VIEW", TableChange{OID: 9, Post: mv})
	require.Equal(t, []string{"CREATE MATERIALIZED VIEW IF NOT EXISTS app.v AS SELECT count(*) AS n FROM app.t1 WITH DATA"}, sqls(p))
	mv2 := view(9, "m", " SELECT count(*) + 1 AS n FROM app.t1;", t1)
	p = plan("CREATE MATERIALIZED VIEW", TableChange{OID: 9, Pre: mv, Post: mv2})
	require.Equal(t, []string{
		"DROP MATERIALIZED VIEW IF EXISTS app.v",
		"CREATE MATERIALIZED VIEW app.v AS SELECT count(*) + 1 AS n FROM app.t1 WITH DATA",
	}, sqls(p))
	// a materialized view's renamed column is renamed in place, keeping its data
	mvCols := view(9, "m", " SELECT count(*) AS n FROM app.t1;", t1, col(1, "n", "bigint"))
	mvRenamed := view(9, "m", " SELECT count(*) AS total FROM app.t1;", t1, col(1, "total", "bigint"))
	p = plan("ALTER MATERIALIZED VIEW", TableChange{OID: 9, Pre: mvCols, Post: mvRenamed})
	require.Equal(t, []string{`ALTER MATERIALIZED VIEW app.v RENAME COLUMN "n" TO "total"`}, sqls(p))
	p = plan("REFRESH MATERIALIZED VIEW", TableChange{OID: 9, Pre: mv, Post: mv})
	require.Equal(t, []string{"REFRESH MATERIALIZED VIEW app.v"}, sqls(p))
	require.Equal(t, &ObjectRef{Kind: KindRelation, Name: "app.v"}, p.Statements[0].OnlyIfExists)

	// a view on a table replicated under another name is not replicated
	p = plan("CREATE VIEW", TableChange{OID: 9, Post: view(9, "v", "SELECT 1", []RelRef{{OID: 2, Schema: "app", Name: "t2", QName: "app.t2"}})})
	require.Empty(t, p.Statements)
	require.Len(t, infos(p), 1)

	// dropped views, dependents first
	p, err := PlanMessage(&Message{Dropped: []DroppedObject{
		{ObjectType: "view", Identity: "app.base"},
		{ObjectType: "type", Identity: "app.base"},
		{ObjectType: "materialized view", Identity: "app.dependent"},
	}}, targets)
	require.NoError(t, err)
	require.Equal(t, []string{"DROP MATERIALIZED VIEW IF EXISTS app.dependent", "DROP VIEW IF EXISTS app.base"}, sqls(p))
}
