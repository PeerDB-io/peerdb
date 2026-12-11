package ddl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ACLs come from GRANT and REVOKE messages, not from other messages that may predate them.
func TestACLsOnlyFromGrantMessages(t *testing.T) {
	state := func(owner string, acl ...string) *TableState {
		return &TableState{
			Schema: "app", Name: "t", QName: "app.t", Relkind: "r", Owner: owner, ACL: acl,
			Columns: []Column{{Name: "id", Type: "int", Attnum: 1}},
		}
	}
	stored := func(states objectStates) *TableState {
		s, err := getState[TableState](states, classRelation, 100)
		require.NoError(t, err)
		return s
	}
	states := make(objectStates)
	_, err := setState(states, classRelation, 100, state("o", "o=arwdDxtm/o", "r=r/o"))
	require.NoError(t, err)

	// a COMMENT that read the table before the GRANT committed
	_, err = prepareMessage(&Message{Tag: "COMMENT", Tables: []TableChange{{OID: 100, Post: state("o")}}}, states)
	require.NoError(t, err)
	require.Equal(t, []string{"o=arwdDxtm/o", "r=r/o"}, stored(states).ACL)

	// a GRANT: the ACL read when the message was pulled
	msg := &Message{Tag: "GRANT", Scope: ScopeACL, ACLs: []ACLState{{OID: 100, Owner: "o", ACL: []string{"o=arwdDxtm/o"}}}}
	_, err = prepareMessage(msg, states)
	require.NoError(t, err)
	require.Equal(t, []string{"o=arwdDxtm/o"}, stored(states).ACL)

	// an owner change rewrites the ACL
	_, err = prepareMessage(&Message{Tag: "ALTER TABLE", Tables: []TableChange{{OID: 100, Post: state("p", "p=arwdDxtm/p")}}}, states)
	require.NoError(t, err)
	require.Equal(t, []string{"p=arwdDxtm/p"}, stored(states).ACL)
}
