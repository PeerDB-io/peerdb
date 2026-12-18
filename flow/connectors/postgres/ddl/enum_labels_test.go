package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

func TestEnumRenameRewrites(t *testing.T) {
	mood := func(labels ...string) *TypeState {
		s := &TypeState{Schema: "app", Name: "mood", QName: "app.mood", TypType: "e", OID: 50}
		for i, l := range labels {
			s.EnumLabels = append(s.EnumLabels, EnumLabel{Label: l, OID: OID(60 + i)})
		}
		return s
	}
	states := make(objectStates)
	_, err := setState(states, classType, 50, mood("sad", "ok"))
	require.NoError(t, err)
	_, err = setState(states, classRelation, 100, &TableState{
		Schema: "app", Name: "t1", QName: "app.t1",
		Columns: []Column{{Name: "id", TypeOID: 20}, {Name: "m", TypeOID: 50}, {Name: "hidden", TypeOID: 50}},
	})
	require.NoError(t, err)
	mappings := []*protos.TableMapping{
		{SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "dst.t1", Exclude: []string{"hidden"}},
	}

	rewrites, err := enumRewrites(states, mappings)
	require.NoError(t, err)
	require.Empty(t, rewrites)

	// RENAME VALUE 'sad' TO 'blue'
	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: 50, Post: mood("blue", "ok")}}}, states)
	require.NoError(t, err)
	rewrites, err = enumRewrites(states, mappings)
	require.NoError(t, err)
	require.Equal(t, []labelRewrite{{table: "dst.t1", column: "m", from: "sad", to: "blue"}}, rewrites)

	// RENAME VALUE 'blue' TO 'grey': rows with either former name become grey
	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: 50, Post: mood("grey", "ok")}}}, states)
	require.NoError(t, err)
	rewrites, err = enumRewrites(states, mappings)
	require.NoError(t, err)
	require.ElementsMatch(t, []labelRewrite{
		{table: "dst.t1", column: "m", from: "sad", to: "grey"},
		{table: "dst.t1", column: "m", from: "blue", to: "grey"},
	}, rewrites)

	// ADD VALUE 'sad': the name is a label again, so rows with it keep it
	added := mood("grey", "ok")
	added.EnumLabels = append(added.EnumLabels, EnumLabel{Label: "sad", OID: 70})
	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: 50, Post: added}}}, states)
	require.NoError(t, err)
	rewrites, err = enumRewrites(states, mappings)
	require.NoError(t, err)
	require.Equal(t, []labelRewrite{{table: "dst.t1", column: "m", from: "blue", to: "grey"}}, rewrites)

	// DROP TYPE forgets it
	updates, err := prepareMessage(&Message{Types: []TypeChange{{OID: 50}}}, states)
	require.NoError(t, err)
	require.Len(t, updates, 2)
	rewrites, err = enumRewrites(states, mappings)
	require.NoError(t, err)
	require.Empty(t, rewrites)
}
