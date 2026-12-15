package ddl

import (
	"slices"
)

// addACLChanges turns a GRANT, REVOKE or DROP OWNED message into changes of the mirrored
// relations' owner and ACL, as read when the message was pulled.
func addACLChanges(msg *Message, states objectStates) error {
	for _, acl := range msg.ACLs {
		pre, err := getState[TableState](states, classRelation, acl.OID)
		if err != nil {
			return err
		}
		if pre == nil {
			continue
		}
		post, err := copyTableState(pre)
		if err != nil {
			return err
		}
		post.Owner, post.ACL = acl.Owner, acl.ACL
		msg.Tables = append(msg.Tables, TableChange{OID: acl.OID, Pre: pre, Post: post})
	}
	return nil
}

// keepACL keeps the stored ACL in a message that is not a GRANT or REVOKE: GRANT and REVOKE take
// no lock that orders them with other DDL, so another message can carry an older ACL. An owner
// change rewrites the ACL and is ordered, so its ACL is kept.
func keepACL(pre, post *TableState) {
	if post.Owner == pre.Owner {
		post.ACL = slices.Clone(pre.ACL)
	}
}
