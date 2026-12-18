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
	// renamed on the source since the mirror started: the mapping keeps its former name
	_, err = setState(states, classRelation, 100, &TableState{
		Schema: "app", Name: "t1_renamed", QName: "app.t1_renamed",
		Columns: []Column{{Name: "id", TypeOID: 20}, {Name: "m", TypeOID: 50}, {Name: "hidden", TypeOID: 50}},
	})
	require.NoError(t, err)
	// a table outside the mirror, under the mapped table's former name
	_, err = setState(states, classRelation, 101, &TableState{
		Schema: "app", Name: "t1", QName: "app.t1", Columns: []Column{{Name: "m", TypeOID: 50}},
	})
	require.NoError(t, err)
	mappings := map[OID]*protos.TableMapping{
		100: {SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "dst.t1", Exclude: []string{"hidden"}},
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

	// RENAME VALUE 'grey' TO 'blue' and back: the name means the same label again, with no notice
	back := &Message{Types: []TypeChange{{OID: 50, Post: mood("blue", "ok")}}}
	notices, err := reusedLabelNotices(states, back)
	require.NoError(t, err)
	require.Empty(t, notices)
	_, err = prepareMessage(back, states)
	require.NoError(t, err)
	rewrites, err = enumRewrites(states, mappings)
	require.NoError(t, err)
	require.ElementsMatch(t, []labelRewrite{
		{table: "dst.t1", column: "m", from: "sad", to: "blue"},
		{table: "dst.t1", column: "m", from: "grey", to: "blue"},
	}, rewrites)
	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: 50, Post: mood("grey", "ok")}}}, states)
	require.NoError(t, err)

	// ADD VALUE 'sad': the name is a label again, so rows with it keep it, and a row from before the
	// rename may now diverge: that pages
	added := mood("grey", "ok")
	added.EnumLabels = append(added.EnumLabels, EnumLabel{Label: "sad", OID: 70})
	addMsg := &Message{Types: []TypeChange{{OID: 50, Post: added}}}
	notices, err = reusedLabelNotices(states, addMsg)
	require.NoError(t, err)
	require.Equal(t, []Notice{{Object: "app.mood", Page: true, Message: `enum label "sad" of app.mood was renamed to "grey" ` +
		`and is now another label of the type: rows written with "sad" by transactions that began before the rename and ` +
		`committed after this statement are replicated with "sad" instead of "grey"; if any were in flight, resync the ` +
		`tables with columns of this type`}}, notices)
	_, err = prepareMessage(addMsg, states)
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

// Arrays of the enum, domains over it and arrays of those domains hold its labels too; an array of
// a domain over an array of it, and a composite type with an enum attribute, are not rewritten.
func TestEnumRenameRewritesArraysAndDomains(t *testing.T) {
	const moodOID, moodArrayOID, domainOID, domainArrayOID, moodsDomainOID, moodsDomainArrayOID = 50, 51, 52, 53, 54, 55
	mood := func(label string) *TypeState {
		return &TypeState{
			Schema: "app", Name: "mood", QName: "app.mood", TypType: "e", OID: moodOID, ArrayOID: moodArrayOID,
			EnumLabels: []EnumLabel{{Label: label, OID: 60}, {Label: "ok", OID: 61}},
		}
	}
	states := make(objectStates)
	for oid, typ := range map[OID]*TypeState{
		moodOID: mood("sad"),
		domainOID: {
			Schema: "app", Name: "mood_d", QName: "app.mood_d", TypType: "d", OID: domainOID, ArrayOID: domainArrayOID,
			BaseTypeOID: ptr(OID(moodOID)), BaseType: ptr("app.mood"),
		},
		moodsDomainOID: {
			Schema: "app", Name: "moods_d", QName: "app.moods_d", TypType: "d", OID: moodsDomainOID, ArrayOID: moodsDomainArrayOID,
			BaseTypeOID: ptr(OID(moodArrayOID)), BaseType: ptr("app.mood[]"),
		},
		70: {
			Schema: "app", Name: "pair", QName: "app.pair", TypType: "c", OID: 70, ArrayOID: 71,
			Attributes: []TypeAttribute{{Name: "m", Type: "app.mood", TypeOID: moodOID, Attnum: 1}},
		},
	} {
		_, err := setState(states, classType, oid, typ)
		require.NoError(t, err)
	}
	_, err := setState(states, classRelation, 100, &TableState{
		Schema: "app", Name: "t1", QName: "app.t1",
		Columns: []Column{
			{Name: "m", TypeOID: moodOID},
			{Name: "Ms", TypeOID: moodArrayOID},
			{Name: "d", TypeOID: domainOID},
			{Name: "ds", TypeOID: domainArrayOID},
			{Name: "md", TypeOID: moodsDomainOID},
			{Name: "mds", TypeOID: moodsDomainArrayOID},
			{Name: "p", TypeOID: 70},
			{Name: "ps", TypeOID: 71},
		},
	})
	require.NoError(t, err)
	mappings := map[OID]*protos.TableMapping{100: {SourceTableIdentifier: "app.t1", DestinationTableIdentifier: "dst.t1"}}

	_, err = prepareMessage(&Message{Types: []TypeChange{{OID: moodOID, Post: mood("blue")}}}, states)
	require.NoError(t, err)
	rewrites, err := enumRewrites(states, mappings)
	require.NoError(t, err)
	require.ElementsMatch(t, []labelRewrite{
		{table: "dst.t1", column: "m", from: "sad", to: "blue"},
		{table: "dst.t1", column: "Ms", from: "sad", to: "blue", array: true},
		{table: "dst.t1", column: "d", from: "sad", to: "blue"},
		{table: "dst.t1", column: "ds", from: "sad", to: "blue", array: true},
		{table: "dst.t1", column: "md", from: "sad", to: "blue", array: true},
	}, rewrites)
}
