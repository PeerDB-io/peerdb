package ddl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A table's DDL read the enum it depends on before another transaction renamed a label, and
// committed after it: planning it must not add the old label back.
func TestStaleDependencyAfterEnumRename(t *testing.T) {
	mood := func(labels ...string) TypeState {
		s := TypeState{Schema: "app", Name: "mood", QName: "app.mood", TypType: "e", OID: 50}
		for i, l := range labels {
			s.EnumLabels = append(s.EnumLabels, EnumLabel{Label: l, OID: OID(60 + i)})
		}
		return s
	}
	t1 := func(deps ...TypeState) *TableState {
		return &TableState{
			Schema: "app", Name: "t1", QName: "app.t1", Relkind: "r", ReplicaIdentity: "d", Persistence: "p",
			Columns:   []Column{{Name: "id", Type: "bigint", Attnum: 1}, {Name: "m", Type: "app.mood", TypeOID: 50, Attnum: 2}},
			DependsOn: Dependencies{Types: deps},
		}
	}
	states := make(objectStates)
	stored := mood("sad", "happy")
	_, err := states.setType(50, &stored)
	require.NoError(t, err)
	_, err = states.setTable(100, t1(mood("sad", "happy")))
	require.NoError(t, err)

	// RENAME VALUE 'happy' TO 'glad', in stream order
	renamed := mood("sad", "glad")
	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: 50, Post: &renamed}}}, states)
	require.NoError(t, err)

	// then the table's DDL, with the enum as it read it before the rename
	post := t1(mood("sad", "happy"))
	post.Columns = append(post.Columns, Column{Name: "n", Type: "integer", TypeOID: 23, Attnum: 3})
	msg := &Message{Tables: []TableChange{{OID: 100, Post: post}}}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	require.Equal(t, []EnumLabel{{Label: "sad", OID: 60}, {Label: "glad", OID: 61}}, msg.Tables[0].Post.DependsOn.Types[0].EnumLabels)

	plan, err := PlanMessage(msg, mapResolver{100: {DestinationTable: "app.t1"}})
	require.NoError(t, err)
	for _, st := range plan.Statements {
		require.NotContains(t, st.SQL, "'happy'", "%s", strings.Join(sqls(plan), "\n"))
	}
	require.Contains(t, strings.Join(sqls(plan), "\n"), "ADD COLUMN")
}

func indexNames(s *TableState) []string {
	names := make([]string, 0, len(s.Indexes))
	for _, i := range s.Indexes {
		names = append(names, i.Name)
	}
	return names
}

// Messages that are not ordered against CREATE INDEX and DROP INDEX must not undo them.
func TestUnserializedIndexChanges(t *testing.T) {
	idx := func(oid OID, name string, valid bool) Index {
		return Index{
			OID: oid, Name: name, Valid: valid, Using: ptr("btree (k)"),
			Def: "CREATE INDEX " + name + " ON app.t USING btree (k)",
		}
	}
	tbl := func(acl []string, indexes ...Index) *TableState {
		return &TableState{
			Schema: "app", Name: "t", QName: "app.t", Relkind: "r", ReplicaIdentity: "d", Persistence: "p", Owner: "o",
			Columns: []Column{{Name: "id", Type: "int", Attnum: 1}, {Name: "k", Type: "int", Attnum: 2}},
			ACL:     acl, Indexes: indexes,
		}
	}
	stored := func(states objectStates) *TableState {
		s, err := states.table(100)
		require.NoError(t, err)
		return s
	}
	newStates := func(s *TableState) objectStates {
		states := make(objectStates)
		_, err := states.setTable(100, s)
		require.NoError(t, err)
		return states
	}
	comment := func(snapshot bool, post *TableState) *Message {
		return &Message{Tag: "COMMENT", Snapshot: snapshot, Tables: []TableChange{{OID: 100, Post: post}}}
	}

	// I: a REPEATABLE READ snapshot from before a CREATE INDEX does not drop it
	states := newStates(tbl(nil, idx(1, "a", true), idx(2, "b", true)))
	_, err := prepareMessage(comment(true, tbl(nil, idx(1, "a", true))), states)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, indexNames(stored(states)))

	// J: nor brings back an index dropped after it
	states = newStates(tbl(nil, idx(1, "a", true)))
	_, err = prepareMessage(comment(true, tbl(nil, idx(1, "a", true), idx(3, "gone", true))), states)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, indexNames(stored(states)))

	// but its own statement's index changes apply: a rename, and an ALTER TYPE rebuild
	states = newStates(tbl(nil, idx(1, "a", true), idx(2, "b", true)))
	msg := &Message{
		Tag: "ALTER TABLE", Snapshot: true,
		Commands: []Command{{ObjectType: "index", ObjID: ptr(OID(1))}},
		Tables:   []TableChange{{OID: 100, Post: tbl(nil, idx(1, "a2", true), idx(9, "b", true))}},
	}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	require.Equal(t, []string{"a2", "b"}, indexNames(stored(states)))
	require.Equal(t, OID(9), stored(states).Indexes[1].OID)

	// in READ COMMITTED the message's index set is current
	states = newStates(tbl(nil, idx(1, "a", true), idx(2, "b", true)))
	_, err = prepareMessage(comment(false, tbl(nil, idx(1, "a", true))), states)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, indexNames(stored(states)))

	// CREATE INDEX CONCURRENTLY whose index an earlier-streamed message saw as not yet valid
	states = newStates(tbl(nil, idx(1, "a", true), idx(2, "cic", false)))
	msg = &Message{
		Tag: "CREATE INDEX", Scope: ScopeIndex,
		Commands: []Command{{ObjectType: "index", ObjID: ptr(OID(2))}},
		Tables:   []TableChange{{OID: 100, Post: tbl(nil, idx(1, "a", true), idx(2, "cic", true))}},
	}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	require.True(t, stored(states).Indexes[1].Valid)
	plan, err := PlanMessage(msg, mapResolver{100: {DestinationTable: "app.t"}})
	require.NoError(t, err)
	require.Contains(t, strings.Join(sqls(plan), "\n"), "cic")
}
