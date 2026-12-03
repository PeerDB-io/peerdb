package ddl

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// withACLs adds the current owner and ACL of each mirrored relation to the payload ("acls").
func withACLs(ctx context.Context, conn *pgx.Conn, payload []byte, relIDs []uint32) ([]byte, error) {
	rows, err := conn.Query(ctx, `SELECT oid, pg_get_userbyid(relowner), relacl::text[] FROM pg_class WHERE oid = ANY($1)`,
		relIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to read ACLs of mirrored tables: %w", err)
	}
	acls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ACLState, error) {
		var a ACLState
		var oid uint32
		err := row.Scan(&oid, &a.Owner, &a.ACL)
		a.OID = OID(oid)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read ACLs of mirrored tables: %w", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, err
	}
	if m["acls"], err = json.Marshal(acls); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

// addACLChanges turns a GRANT, REVOKE or DROP OWNED message into changes of the mirrored
// relations' owner and ACL, as read when the message was pulled.
func addACLChanges(msg *Message, states objectStates) error {
	for _, acl := range msg.ACLs {
		pre, err := states.table(acl.OID)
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
