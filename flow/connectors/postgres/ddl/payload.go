package ddl

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// OID is a Postgres object identifier. capture.sql renders oids as JSON strings (to_jsonb of
// an oid), but numbers are accepted too.
type OID uint32

func (o *OID) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		*o = 0
		return nil
	}
	s := string(b)
	if len(b) >= 2 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return fmt.Errorf("invalid oid %s: %w", string(b), err)
	}
	*o = OID(v)
	return nil
}

// Message is one captured DDL statement (or one capture failure, when Error is set).
type Message struct {
	// managedFunctions and managedSequences are the stored states of the functions and sequences
	// the message changes or drops that replication manages (see prepareMessage). The source does
	// not send them.
	managedFunctions map[OID]*FunctionState
	managedSequences map[OID]*SequenceState

	Event     string          `json:"event"` // ddl_command_end or sql_drop
	Tag       string          `json:"tag"`   // command tag, e.g. ALTER TABLE
	Error     string          `json:"error,omitempty"`
	SQLState  string          `json:"sqlstate,omitempty"`
	Query     string          `json:"query"` // diagnostic only: the whole client query string
	Scope     string          `json:"scope"` // "", ScopeIndex or ScopeACL; the applier handles it
	Commands  []Command       `json:"commands"`
	Dropped   []DroppedObject `json:"dropped"`
	Tables    []TableChange   `json:"tables"`
	Types     []TypeChange    `json:"types"`
	Functions []FunctionState `json:"functions"`
	Sequences []SequenceState `json:"sequences"`
	ACLs      []ACLState      `json:"acls"` // ScopeACL: the mirrored relations' owners and ACLs
	Version   int             `json:"v"`
	// Snapshot is set when the statement ran in REPEATABLE READ or SERIALIZABLE: its states come
	// from the transaction's snapshot and may miss concurrent index and ACL changes
	Snapshot bool `json:"snapshot"`
}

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

// Command is a row of pg_event_trigger_ddl_commands().
type Command struct {
	ClassID        *string `json:"classid"`
	ObjID          *OID    `json:"objid"`
	ObjSubID       *int32  `json:"objsubid"`
	Schema         *string `json:"schema"`
	Identity       *string `json:"identity"`
	OwningRelation *OID    `json:"owning_relation"`
	CommandTag     string  `json:"command_tag"`
	ObjectType     string  `json:"object_type"`
}

// DroppedObject is a row of pg_event_trigger_dropped_objects().
type DroppedObject struct {
	Schema       *string  `json:"schema"`
	Name         *string  `json:"name"`
	ClassID      string   `json:"classid"`
	ObjectType   string   `json:"object_type"`
	Identity     string   `json:"identity"`
	AddressNames []string `json:"address_names"`
	AddressArgs  []string `json:"address_args"`
	ObjID        OID      `json:"objid"`
	ObjSubID     int32    `json:"objsubid"`
	Original     bool     `json:"original"`
	Normal       bool     `json:"normal"`
}

// TableChange is a relation (table, partitioned table, foreign table, view or materialized
// view) before and after the statement. Post is nil when it was dropped.
type TableChange struct {
	// Pre is the state PeerDB last stored for the oid, which the applier fills from
	// peerdb_ddl_object_state; nil when PeerDB has none. The source does not send it.
	Pre       *TableState `json:"pre"`
	Post      *TableState `json:"post"`
	Rewritten *int        `json:"rewritten"` // pg_event_trigger_table_rewrite_reason() bits, if rewritten
	OID       OID         `json:"oid"`
}

// Rewrite reasons (AT_REWRITE_* in tablecmds.c).
const (
	RewriteAlterPersistence = 0x01
	RewriteDefaultValue     = 0x02
	RewriteColumnRewrite    = 0x04
	RewriteAccessMethod     = 0x08
)

type TableState struct {
	PartitionKey    *string      `json:"partition_key"`
	Comment         *string      `json:"comment"`
	ViewDef         *string      `json:"view_def"`
	PartitionBound  *string      `json:"partition_bound"`
	OfType          *OID         `json:"of_type"` // the composite type of a typed table, whose columns come from it
	Persistence     string       `json:"persistence"`
	Name            string       `json:"name"`
	ReplicaIdentity string       `json:"replica_identity"` // d n f i
	Owner           string       `json:"owner"`
	Schema          string       `json:"schema"`
	Relkind         string       `json:"relkind"` // r p f v m
	QName           string       `json:"qname"`   // quoted, schema-qualified
	DependsOn       Dependencies `json:"depends_on"`
	Reloptions      []string     `json:"reloptions"`
	Parents         []RelRef     `json:"parents"`
	Children        []ChildRef   `json:"children"` // partitions or inheritance children
	ACL             []string     `json:"acl"`      // aclitem text, nil = default privileges
	Columns         []Column     `json:"columns"`
	Constraints     []Constraint `json:"constraints"`
	Indexes         []Index      `json:"indexes"`
	Triggers        []Trigger    `json:"triggers"`
	Policies        []Policy     `json:"policies"`
	OID             OID          `json:"oid"`
	RLSForced       bool         `json:"rls_forced"`
	RLS             bool         `json:"rls"`
}

type RelRef struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
	QName  string `json:"qname"`
	OID    OID    `json:"oid"`
}

// ChildRef is a partition or inheritance child of a table. DDL on a table recurses into its
// children without describing them, so the table's list of them is what tells attaching,
// detaching, creating and dropping one apart.
type ChildRef struct {
	Bound  *string `json:"bound"` // partition bound (FOR VALUES ... or DEFAULT), nil for inheritance
	Schema string  `json:"schema"`
	Name   string  `json:"name"`
	OID    OID     `json:"oid"`
}

type Column struct {
	Collation     *string `json:"collation"`      // only when it differs from the type's
	GeneratedKind *string `json:"generated_kind"` // s (stored) or v (virtual, PG18+)
	Comment       *string `json:"comment"`
	Statistics    *int    `json:"statistics"` // only when set
	Compression   *string `json:"compression"`
	Default       *string `json:"default"`
	Identity      *string `json:"identity"`  // a (always) or d (by default)
	Storage       *string `json:"storage"`   // only when it differs from the type's
	Generated     *string `json:"generated"` // generation expression
	// MissingValue is the text of the value that rows predating the column read
	// (attmissingval), set when the source stored a fast default instead of rewriting the table
	MissingValue *string `json:"missing_value"`
	Name         string  `json:"name"`
	Type         string  `json:"type"` // format_type, schema-qualified when not in pg_catalog
	TypeOID      OID     `json:"type_oid"`
	Attnum       int16   `json:"attnum"`
	NotNull      bool    `json:"not_null"`
	IsLocal      bool    `json:"is_local"`
	// Inherited is set when the column comes from a parent, even if the table also declares it
	// (as a table attached as a partition does): only the parent's DDL changes it
	Inherited bool `json:"inherited"`
	// DefaultImmutable is set when the default calls only immutable functions
	DefaultImmutable bool `json:"default_immutable"`
}

type Constraint struct {
	IndexOID      *OID    `json:"index_oid"`
	InheritedFrom *OID    `json:"inherited_from"`
	Comment       *string `json:"comment"`
	Name          string  `json:"name"`
	Type          string  `json:"type"` // c f p u t x (n is filtered out)
	Def           string  `json:"def"`  // pg_get_constraintdef, includes NOT VALID when not validated
	OID           OID     `json:"oid"`
	Validated     bool    `json:"validated"`
	IsLocal       bool    `json:"is_local"`
	Deferrable    bool    `json:"deferrable"`
	Deferred      bool    `json:"deferred"` // initially deferred
}

type Index struct {
	Using          *string `json:"using"`          // def after "ON <table> USING ", nil if it could not be split
	ConstraintOID  *OID    `json:"constraint_oid"` // set for indexes backing a constraint
	ParentIndexOID *OID    `json:"parent_index_oid"`
	Comment        *string `json:"comment"`
	Name           string  `json:"name"`
	Def            string  `json:"def"` // pg_get_indexdef
	// KeyColumns are the key columns that are plain columns, in key order
	KeyColumns      []string `json:"key_columns"`
	OID             OID      `json:"oid"`
	Unique          bool     `json:"unique"`
	Primary         bool     `json:"primary"`
	Valid           bool     `json:"valid"`
	ReplicaIdentity bool     `json:"replica_identity"`
}

type Trigger struct {
	InheritedFrom *OID   `json:"inherited_from"`
	Name          string `json:"name"`
	Def           string `json:"def"`     // pg_get_triggerdef, names the source table
	Enabled       string `json:"enabled"` // O D R A
	OID           OID    `json:"oid"`
	FunctionOID   OID    `json:"function_oid"`
}

type Policy struct {
	Using      *string  `json:"using"`
	WithCheck  *string  `json:"with_check"`
	Name       string   `json:"name"`
	Cmd        string   `json:"cmd"`   // r a w d *
	Roles      []string `json:"roles"` // "public" for PUBLIC
	OID        OID      `json:"oid"`
	Permissive bool     `json:"permissive"`
}

type Dependencies struct {
	Types      []TypeState     `json:"types"`
	Functions  []FunctionState `json:"functions"`
	Sequences  []SequenceState `json:"sequences"`
	Relations  []RelRef        `json:"relations"` // relations a view reads
	Extensions []string        `json:"extensions"`
}

// TypeChange is a user-defined type before and after the statement, like TableChange.
type TypeChange struct {
	// Pre is the state PeerDB last stored for the oid, filled by the applier; nil when unknown
	Pre  *TypeState `json:"pre"`
	Post *TypeState `json:"post"`
	OID  OID        `json:"oid"`
}

type TypeState struct {
	Default      *string            `json:"default"`
	Comment      *string            `json:"comment"`
	BaseType     *string            `json:"base_type"`
	BaseTypeOID  *OID               `json:"base_type_oid"`
	RangeSubtype *string            `json:"range_subtype"`
	Schema       string             `json:"schema"`
	Name         string             `json:"name"`
	QName        string             `json:"qname"`
	TypType      string             `json:"typtype"` // e c d r
	Owner        string             `json:"owner"`
	Attributes   []TypeAttribute    `json:"attributes"`
	Constraints  []DomainConstraint `json:"constraints"`
	EnumLabels   []EnumLabel        `json:"enum_labels"`
	OID          OID                `json:"oid"`
	ArrayOID     OID                `json:"array_oid"`
	NotNull      bool               `json:"not_null"`
}

type EnumLabel struct {
	Label string `json:"label"`
	OID   OID    `json:"oid"` // stays the same across RENAME VALUE
}

type TypeAttribute struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	TypeOID OID    `json:"type_oid"`
	Attnum  int16  `json:"attnum"`
}

type DomainConstraint struct {
	Name      string `json:"name"`
	Def       string `json:"def"`
	Validated bool   `json:"validated"`
}

type FunctionState struct {
	Def      *string `json:"def"` // pg_get_functiondef, nil for aggregates and window functions
	Comment  *string `json:"comment"`
	Schema   string  `json:"schema"`
	Name     string  `json:"name"`
	Identity string  `json:"identity"` // regprocedure text, e.g. app.is_ok(integer)
	Kind     string  `json:"kind"`     // f p a w
	Owner    string  `json:"owner"`
	OID      OID     `json:"oid"`
}

type SequenceState struct {
	OwnedBy   *OwnedBy `json:"owned_by"`
	Schema    string   `json:"schema"`
	Name      string   `json:"name"`
	QName     string   `json:"qname"`
	Type      string   `json:"type"`
	Increment int64    `json:"increment"`
	Min       int64    `json:"min"`
	Max       int64    `json:"max"`
	Cache     int64    `json:"cache"`
	Start     int64    `json:"start"`
	OID       OID      `json:"oid"`
	Cycle     bool     `json:"cycle"`
	Identity  bool     `json:"identity"` // backs an identity column
}

type OwnedBy struct {
	TableOID OID   `json:"table_oid"`
	Attnum   int16 `json:"attnum"`
}

// DecodePayload decodes the content of a peerdb_ddl logical message.
func DecodePayload(payload []byte) (*Message, error) {
	var msg Message
	if err := json.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("invalid DDL message: %w", err)
	}
	if msg.Version != Version {
		return nil, fmt.Errorf("DDL message version %d, this PeerDB understands version %d", msg.Version, Version)
	}
	return &msg, nil
}
