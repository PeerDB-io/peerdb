package ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanTypeDependencies(t *testing.T) {
	post := table(col(1, "a", "int"))
	post.DependsOn = Dependencies{
		Extensions: []string{"btree_gist"},
		Types: []TypeState{
			{
				OID: 30, Schema: "s2", Name: "pt", QName: "s2.pt", TypType: "c",
				Attributes: []TypeAttribute{{Attnum: 1, Name: "X y", Type: "integer"}, {Attnum: 2, Name: "m", Type: "app.mood", TypeOID: 10}},
			},
			{
				OID: 20, Schema: "app", Name: "pos", QName: "app.pos", TypType: "d", BaseType: ptr("integer"),
				Default: ptr("1"), NotNull: true, Comment: ptr("d"),
				Constraints: []DomainConstraint{{Name: "pos_check", Def: "CHECK ((VALUE > 0)) NOT VALID"}},
			},
			{
				OID: 10, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e",
				EnumLabels: []EnumLabel{{OID: 1, Label: "it's"}, {OID: 2, Label: "ok"}, {OID: 3, Label: "happy"}},
			},
			{OID: 40, Schema: "app", Name: "rng", QName: "app.rng", TypType: "r", RangeSubtype: ptr("numeric")},
		},
	}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		`CREATE SCHEMA IF NOT EXISTS "s2"`,
		`CREATE EXTENSION IF NOT EXISTS "btree_gist"`,
		`CREATE TYPE app.mood AS ENUM ('it''s', 'ok', 'happy')`,
		// last first, so that each neighbor exists on an enum that lacks several labels
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'happy'`,
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'ok' BEFORE 'happy'`,
		`ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'it''s' BEFORE 'ok'`,
		`CREATE DOMAIN app.pos AS integer DEFAULT 1 NOT NULL CONSTRAINT "pos_check" CHECK ((VALUE > 0))`,
		`COMMENT ON DOMAIN app.pos IS 'd'`,
		`CREATE TYPE s2.pt AS ("X y" integer, "m" app.mood)`,
		`CREATE TYPE app.rng AS RANGE (subtype = numeric)`,
	}, sqls(plan))
	st := plan.Statements
	require.Equal(t, &ObjectRef{Kind: KindSchema, Name: "app"}, st[0].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindExtension, Name: "btree_gist"}, st[2].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, st[3].OnlyIfMissing)
	require.True(t, st[4].Hoist)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, st[4].OnlyIfExists)
	require.Empty(t, pages(plan))

	// a type the message changes is ensured as it was, and then changed: the hoisted label
	// additions run before the rename
	mood := func(name string, labels ...EnumLabel) *TypeState {
		return &TypeState{OID: 10, Schema: "app", Name: name, QName: "app." + name, TypType: "e", EnumLabels: labels}
	}
	mirrored := table(col(1, "m", "app.mood2"))
	mirrored.DependsOn.Types = []TypeState{*mood("mood2", EnumLabel{OID: 1, Label: "a"}, EnumLabel{OID: 2, Label: "b"})}
	plan, err := PlanMessage(&Message{
		Tables: []TableChange{{OID: t1OID, Pre: mirrored, Post: mirrored}},
		Types: []TypeChange{{
			OID:  10,
			Pre:  mood("mood", EnumLabel{OID: 1, Label: "a"}),
			Post: mood("mood2", EnumLabel{OID: 1, Label: "a"}, EnumLabel{OID: 2, Label: "b"}),
		}},
	}, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE TYPE app.mood AS ENUM ('a')",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'a'",
		`ALTER TYPE app.mood RENAME TO "mood2"`,
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'b' AFTER 'a'",
	}, sqls(plan))
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, plan.Statements[1].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.mood"}, plan.Statements[4].OnlyIfExists)
	require.True(t, plan.Statements[4].Hoist)
}

func TestPlanStandaloneTypes(t *testing.T) {
	enum := func(labels ...EnumLabel) *TypeState {
		return &TypeState{OID: 10, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e", EnumLabels: labels}
	}
	composite := func(name string, attrs ...TypeAttribute) *TypeState {
		return &TypeState{OID: 20, Schema: "app", Name: name, QName: "app." + name, TypType: "c", Attributes: attrs}
	}
	domain := &TypeState{
		OID: 30, Schema: "app", Name: "pos", QName: "app.pos", TypType: "d", BaseType: ptr("integer"),
		Constraints: []DomainConstraint{
			{Name: "a", Def: "CHECK ((VALUE > 0)) NOT VALID"},
			{Name: "b", Def: "CHECK ((VALUE > 1))", Validated: true},
		},
	}
	domain2 := &TypeState{
		OID: 30, Schema: "other", Name: "pos", QName: "other.pos", TypType: "d", BaseType: ptr("integer"),
		Default: ptr("5"), NotNull: true, Comment: ptr("c"),
		Constraints: []DomainConstraint{
			{Name: "a", Def: "CHECK ((VALUE > 0))", Validated: true},
			{Name: "c", Def: "CHECK ((VALUE < 9))", Validated: true},
		},
	}
	msg := &Message{
		Types: []TypeChange{
			{
				OID: 10,
				Pre: enum(EnumLabel{OID: 1, Label: "sad"}, EnumLabel{OID: 2, Label: "ok"}),
				Post: enum(EnumLabel{OID: 3, Label: "first"}, EnumLabel{OID: 1, Label: "blue"},
					EnumLabel{OID: 2, Label: "ok"}, EnumLabel{OID: 4, Label: "last"}),
			},
			{
				OID: 20,
				Pre: composite("pt", TypeAttribute{Attnum: 1, Name: "x", Type: "integer"},
					TypeAttribute{Attnum: 2, Name: "y", Type: "integer"}),
				Post: composite("pt2", TypeAttribute{Attnum: 1, Name: "x1", Type: "bigint"},
					TypeAttribute{Attnum: 3, Name: "z", Type: "text"}),
			},
			{OID: 30, Pre: domain, Post: domain2},
			{OID: 40, Post: enum()}, // created: nothing until a mirrored table uses it
			{
				// the hoisted label addition runs before the rename, so it names the type as it was
				OID: 60,
				Pre: &TypeState{
					OID: 60, Schema: "app", Name: "e1", QName: "app.e1", TypType: "e",
					EnumLabels: []EnumLabel{{OID: 5, Label: "x"}},
				},
				Post: &TypeState{
					OID: 60, Schema: "app", Name: "e2", QName: "app.e2", TypType: "e",
					EnumLabels: []EnumLabel{{OID: 5, Label: "x"}, {OID: 6, Label: "y"}},
				},
			},
			{OID: 50, Pre: &TypeState{TypType: "d", QName: "app.gone", ArrayOID: 51}}, // dropped: handled with the drops
		},
		Dropped: []DroppedObject{
			// what DROP ... CASCADE reports for a domain it drops: the domain, then its array
			{ObjectType: "domain", Identity: "app.gone", ObjID: 50, Normal: true},
			{ObjectType: "type", Identity: "app.gone[]", ObjID: 51, Normal: true},
			{ObjectType: "type", Identity: "app.t9", Normal: true},
		},
	}
	plan, err := PlanMessage(msg, t1Targets)
	require.NoError(t, err)
	require.Equal(t, []string{
		// hoisted, so they run before the rename and name 'sad' by its old name
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'last' AFTER 'ok'",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'first' BEFORE 'sad'",
		"ALTER TYPE app.mood RENAME VALUE 'sad' TO 'blue'",
		`ALTER TYPE app.pt RENAME TO "pt2"`,
		`ALTER TYPE app.pt2 RENAME ATTRIBUTE "x" TO "x1" CASCADE`,
		`ALTER TYPE app.pt2 ALTER ATTRIBUTE "x1" TYPE bigint CASCADE`,
		`ALTER TYPE app.pt2 DROP ATTRIBUTE IF EXISTS "y" CASCADE`,
		`ALTER TYPE app.pt2 ADD ATTRIBUTE "z" text CASCADE`,
		`ALTER DOMAIN app.pos SET SCHEMA "other"`,
		`ALTER DOMAIN other.pos DROP CONSTRAINT IF EXISTS "b"`,
		`ALTER DOMAIN other.pos SET DEFAULT 5`,
		`ALTER DOMAIN other.pos SET NOT NULL`,
		`ALTER DOMAIN other.pos VALIDATE CONSTRAINT "a"`,
		`ALTER DOMAIN other.pos ADD CONSTRAINT "c" CHECK ((VALUE < 9))`,
		`COMMENT ON DOMAIN other.pos IS 'c'`,
		`ALTER TYPE app.e1 RENAME TO "e2"`,
		"ALTER TYPE app.e1 ADD VALUE IF NOT EXISTS 'y' AFTER 'x'",
		"DROP TYPE IF EXISTS app.t9",
		"DROP DOMAIN IF EXISTS app.gone",
	}, sqls(plan))
	for _, st := range plan.Statements {
		require.NotNil(t, st.OnlyIfExists, st.SQL)
		require.Equal(t, strings.Contains(st.SQL, "ADD VALUE"), st.Hoist, st.SQL)
	}
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.pt"}, plan.Statements[3].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindEnumLabel, Parent: "app.mood", Name: "sad"}, plan.Statements[2].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindEnumLabel, Parent: "app.mood", Name: "blue"}, plan.Statements[2].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.e1"}, plan.Statements[16].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindColumn, Parent: "app.pt2", Name: "x"}, plan.Statements[4].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindColumn, Parent: "app.pt2", Name: "x1"}, plan.Statements[4].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindColumn, Parent: "app.pt2", Name: "x1"}, plan.Statements[5].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.pt2"}, plan.Statements[6].OnlyIfExists)
	require.Nil(t, plan.Statements[6].OnlyIfMissing) // DROP ATTRIBUTE IF EXISTS
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "app.pt2"}, plan.Statements[7].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindColumn, Parent: "app.pt2", Name: "z"}, plan.Statements[7].OnlyIfMissing)
	require.Equal(t, &ObjectRef{Kind: KindDomainConstraint, Parent: "other.pos", Name: "a"}, plan.Statements[12].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindType, Name: "other.pos"}, plan.Statements[13].OnlyIfExists)
	require.Equal(t, &ObjectRef{Kind: KindDomainConstraint, Parent: "other.pos", Name: "c"}, plan.Statements[13].OnlyIfMissing)
}

func TestPlanMirroredTableWithoutPreOrPost(t *testing.T) {
	post := table(col(1, "id", "bigint"), col(2, "m", "app.mood"))
	post.DependsOn.Types = []TypeState{{
		OID: 7, Schema: "app", Name: "mood", QName: "app.mood", TypType: "e",
		EnumLabels: []EnumLabel{{OID: 1, Label: "a"}},
	}}
	plan := planDiff(t, nil, post)
	require.Equal(t, []string{
		`CREATE SCHEMA IF NOT EXISTS "app"`,
		"CREATE TYPE app.mood AS ENUM ('a')",
		"ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'a'",
	}, sqls(plan))
	require.Len(t, infos(plan), 1)
	require.Empty(t, pages(plan))

	plan = planDiff(t, table(col(1, "id", "bigint")), nil)
	require.Empty(t, plan.Statements)
	require.Len(t, pages(plan), 1)
	require.Contains(t, pages(plan)[0], "mirrored table dropped on source; destination table")

	// relations outside the targets are ignored
	plan, err := PlanMessage(&Message{Tables: []TableChange{{OID: 999, Pre: table(), Post: table(col(1, "x", "int"))}}}, t1Targets)
	require.NoError(t, err)
	require.Empty(t, plan.Statements)
	require.Empty(t, plan.Notices)
}
