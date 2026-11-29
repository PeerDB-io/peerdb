package ddl

// Target is where a mirrored source table is replicated to.
type Target struct {
	// ExcludedColumns are source columns the mirror does not replicate.
	ExcludedColumns map[string]struct{}
	// ReservedColumns are PeerDB-managed destination columns (synced-at, soft-delete) that
	// replicated DDL must never touch.
	ReservedColumns map[string]struct{}
	// DestinationTable is the quoted, schema-qualified destination table name.
	DestinationTable string
}

// Resolver tells the planner which source relations the mirror replicates.
type Resolver interface {
	// Target returns the destination of a mirrored source relation, by source oid.
	Target(sourceOID OID) (Target, bool)
}

// ObjectKind is the kind of destination object a statement guard refers to.
type ObjectKind string

const (
	KindType      ObjectKind = "type"      // name: quoted qualified type name, checked with to_regtype
	KindFunction  ObjectKind = "function"  // name: regprocedure text, checked with to_regprocedure
	KindRelation  ObjectKind = "relation"  // name: quoted qualified name, checked with to_regclass
	KindSchema    ObjectKind = "schema"    // name: unquoted schema name
	KindExtension ObjectKind = "extension" // name: unquoted extension name

	// The kinds below name an object inside a relation or type. Their Name is the parent's
	// quoted qualified name (as to_regclass or to_regtype accept it), a NUL byte ("\x00"), and
	// the object's own name, unquoted (see subRef). A missing parent means a missing object.

	// KindColumn: <relation> NUL <column>. Exists if pg_attribute has a live column of that
	// name: attrelid = to_regclass(<relation>), attname = <column>, attnum > 0, NOT
	// attisdropped. For a composite type's attributes, <relation> is the type's quoted
	// qualified name, which to_regclass resolves to the type's relation (pg_type.typrelid).
	KindColumn ObjectKind = "column"
	// KindIdentity: <relation> NUL <column>, like KindColumn. Exists if that live column is an
	// identity column (attidentity <> '').
	KindIdentity ObjectKind = "identity"
	// KindConstraint: <relation> NUL <constraint>. Exists if pg_constraint has conrelid =
	// to_regclass(<relation>) and conname = <constraint>.
	KindConstraint ObjectKind = "constraint"
	// KindIndex: name: quoted qualified index name, checked with to_regclass (not a NUL pair).
	KindIndex ObjectKind = "index"
	// KindTrigger: <relation> NUL <trigger>. Exists if pg_trigger has tgrelid =
	// to_regclass(<relation>), tgname = <trigger> and NOT tgisinternal.
	KindTrigger ObjectKind = "trigger"
	// KindPolicy: <relation> NUL <policy>. Exists if pg_policy has polrelid =
	// to_regclass(<relation>) and polname = <policy>.
	KindPolicy ObjectKind = "policy"
	// KindEnumLabel: <type> NUL <label>. Exists if pg_enum has enumtypid = to_regtype(<type>)
	// and enumlabel = <label>.
	KindEnumLabel ObjectKind = "enum label"
	// KindDomainConstraint: <type> NUL <constraint>. Exists if pg_constraint has contypid =
	// to_regtype(<type>) and conname = <constraint>.
	KindDomainConstraint ObjectKind = "domain constraint"
)

// ObjectRef names a destination object for a guard.
type ObjectRef struct {
	Kind ObjectKind
	Name string
}

// subRef names an object inside a relation or type: parent is quoted and qualified, name is
// the object's unquoted name.
func subRef(kind ObjectKind, parent, name string) *ObjectRef {
	return &ObjectRef{Kind: kind, Name: parent + "\x00" + name}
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
