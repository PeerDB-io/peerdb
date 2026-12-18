package ddl

import "github.com/PeerDB-io/peerdb/flow/pkg/common"

// Target is where a mirrored source table is replicated to.
type Target struct {
	// ExcludedColumns are source columns the mirror does not replicate.
	ExcludedColumns map[string]struct{}
	// ReservedColumns are PeerDB-managed destination columns (synced-at, soft-delete) that
	// replicated DDL must never touch.
	ReservedColumns map[string]struct{}
	Destination     common.QualifiedTable
	// Depth is 0 for a mirrored table, and n for a partition or inheritance child n levels below
	// one, which the destination has under its source name (see withDescendants).
	Depth int
}

// ObjectKind is the kind of destination object a statement guard refers to.
type ObjectKind string

const (
	KindType      ObjectKind = "type"      // name: quoted qualified type name, checked with to_regtype
	KindFunction  ObjectKind = "function"  // name: regprocedure text, checked with to_regprocedure
	KindRelation  ObjectKind = "relation"  // name: quoted qualified name, checked with to_regclass
	KindSchema    ObjectKind = "schema"    // name: unquoted schema name
	KindExtension ObjectKind = "extension" // name: unquoted extension name
	KindIndex     ObjectKind = "index"     // name: quoted qualified index name, checked with to_regclass

	// The kinds below name an object inside the relation or type in ObjectRef.Parent.
	KindColumn           ObjectKind = "column" // also a composite type's attribute
	KindIdentity         ObjectKind = "identity"
	KindConstraint       ObjectKind = "constraint"
	KindTrigger          ObjectKind = "trigger"
	KindPolicy           ObjectKind = "policy"
	KindEnumLabel        ObjectKind = "enum label"
	KindDomainConstraint ObjectKind = "domain constraint"
	// KindPartition is the membership of the relation Name, quoted and qualified, in Parent:
	// a partition of it or an inheritance child.
	KindPartition ObjectKind = "partition"
)

// ObjectRef names a destination object for a guard.
type ObjectRef struct {
	Kind ObjectKind
	// Parent is the quoted, qualified relation or type that contains a sub-object kind.
	Parent string
	Name   string
}

// subRef names an object inside a relation or type: parent is quoted and qualified, name is
// the object's unquoted name.
func subRef(kind ObjectKind, parent, name string) *ObjectRef {
	return &ObjectRef{Kind: kind, Parent: parent, Name: name}
}

// Statement is one destination statement, with conditions the applier checks first. Every
// guard must hold for the statement to run: a rename, for example, has OnlyIfExists on the old
// name and OnlyIfMissing on the new one. Guards (or IF [NOT] EXISTS) make plans idempotent: the
// destination's own catalog propagates renames to dependent objects, so part of a change may
// already be there, and running a plan on a destination already at the post state does nothing.
type Statement struct {
	// OnlyIfExists skips the statement when the object does not exist on the destination.
	OnlyIfExists *ObjectRef
	// OnlyIfMissing skips the statement when the object already exists on the destination.
	OnlyIfMissing *ObjectRef
	SQL           string
	// OnlyIfAllExist skips the statement when any of these objects does not exist on the
	// destination, like OnlyIfExists for several objects (e.g. every non-mirrored relation a
	// view reads).
	OnlyIfAllExist []ObjectRef
	// RequiresRoles skips the statement, with a notice, when any of these roles is missing on
	// the destination. Roles are cluster-wide and are never replicated.
	RequiresRoles []string
	// Hoist statements run in their own committed transaction before the batch that contains
	// the message (ALTER TYPE ... ADD VALUE, whose new value cannot be used in the transaction
	// that added it). They must be idempotent.
	Hoist bool
}

// Notice is something the operator must know about. Page notices stop DDL replication for the
// mirror until an operator acts, for example a table rewrite whose recomputed values cannot be
// reproduced on the destination.
type Notice struct {
	Object  string // source object, e.g. app.t1
	Message string
	Page    bool
}

// Plan is what the destination must run, in order, to reproduce one captured statement.
type Plan struct {
	Statements []Statement
	Notices    []Notice
}
