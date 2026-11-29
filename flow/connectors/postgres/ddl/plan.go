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
)

// ObjectRef names a destination object for a guard.
type ObjectRef struct {
	Kind ObjectKind
	Name string
}

// Statement is one destination statement, with conditions the applier checks first.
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
