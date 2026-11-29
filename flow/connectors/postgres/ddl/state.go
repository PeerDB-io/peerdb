package ddl

// Message scopes: what part of the destination a message may change.
const (
	// ScopeIndex messages come from plain CREATE INDEX, which is not serialized with other DDL
	// on the table (its lock does not conflict with itself), so the state it carries may miss a
	// concurrent change: only the indexes it created are applied.
	ScopeIndex = "index"
	// ScopeACL messages come from GRANT, REVOKE and DROP OWNED, which do not say what they changed:
	// they carry the mirrored relations' ACLs, read when the message was pulled (ACLs).
	ScopeACL = "acl"
)

// ACLState is a relation's owner and ACL.
type ACLState struct {
	Owner string   `json:"owner"`
	ACL   []string `json:"acl"` // aclitem text, nil = default privileges
	OID   OID      `json:"oid"`
}
