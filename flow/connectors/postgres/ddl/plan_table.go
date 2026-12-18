package ddl

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// Phases of a table diff, in the order their statements run.
const (
	phaseRename      = iota // column, constraint and index renames
	phaseDrop               // constraints, indexes, policies and triggers that go away or change
	phaseAlterColumn        // column property changes
	phaseAddColumn
	phaseDropColumn
	phaseCreate // constraints and indexes
	phaseOther  // triggers, policies, RLS, reloptions, replica identity, comments, owner, ACL
	phaseChildren
	numPhases
)

const rewriteNotice = "values recomputed by a table rewrite on the source are not replicated; resync this table"

func (p *planner) planMirroredTable(tc *TableChange, target Target) {
	descendant := target.Depth > 0
	if tc.Post == nil {
		// a dropped descendant leaves its parent's list of children, whose diff drops it
		if !descendant {
			object := ""
			if tc.Pre != nil {
				object = tc.Pre.QName
			}
			p.notice(object, true, "mirrored table dropped on source; destination table %s left in place", target.Destination.String())
		}
		return
	}
	post := tc.Post
	p.deps.add(&post.DependsOn, post.QName)
	pre := tc.Pre
	if pre == nil {
		if !descendant {
			p.notice(post.QName, false,
				"PeerDB has no stored state of %s, so only its dependencies are ensured; the destination table is verified as is",
				post.QName)
			if tc.Rewritten != nil {
				p.notice(post.QName, true, "%s", rewriteNotice)
			}
			return
		}
		// a new descendant, which its parent's diff creates with what it inherits
		pre = &TableState{
			OID: post.OID, Schema: post.Schema, Name: post.Name, QName: post.QName, Relkind: post.Relkind,
			Persistence: post.Persistence, ReplicaIdentity: "d", PartitionKey: post.PartitionKey,
			PartitionBound: post.PartitionBound, OfType: post.OfType, Parents: post.Parents,
		}
	}
	var renames []Statement
	if descendant {
		// descendants keep their source names on the destination
		from := common.QualifiedTable{Namespace: pre.Schema, Table: pre.Name}
		if pre.Schema != post.Schema {
			to := common.QualifiedTable{Namespace: post.Schema, Table: pre.Name}
			renames = append(renames, Statement{
				SQL:           "ALTER TABLE " + from.String() + " SET SCHEMA " + qi(post.Schema),
				OnlyIfExists:  &ObjectRef{Kind: KindRelation, Name: from.String()},
				OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: to.String()},
			})
			from = to
		}
		if pre.Name != post.Name {
			to := common.QualifiedTable{Namespace: post.Schema, Table: post.Name}
			renames = append(renames, Statement{
				SQL:           "ALTER TABLE " + from.String() + " RENAME TO " + qi(post.Name),
				OnlyIfExists:  &ObjectRef{Kind: KindRelation, Name: from.String()},
				OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: to.String()},
			})
		}
		target.Destination = common.QualifiedTable{Namespace: post.Schema, Table: post.Name}
	} else if pre.QName != post.QName {
		// the mirror maps tables by name, so the destination table keeps its own
		p.notice(post.QName, false,
			"%s was renamed or moved to %s on the source; the destination table %s keeps its name",
			pre.QName, post.QName, target.Destination.String())
	}
	d := &tableDiff{
		p:      p,
		pre:    pre,
		post:   post,
		target: target,
		dest:   target.Destination.String(),
		// a typed table's columns are its type's, which ALTER TYPE ... CASCADE changes
		typed: pre.OfType != nil || post.OfType != nil,
	}
	d.out[phaseRename] = renames
	d.diff()
	if tc.Rewritten != nil && d.rewriteLosesValues(*tc.Rewritten) {
		p.notice(post.QName, true, "%s", rewriteNotice)
	}
	for _, phase := range d.out {
		p.tables = append(p.tables, phase...)
	}
}

type tableDiff struct {
	p      *planner
	pre    *TableState
	post   *TableState
	dest   string
	target Target
	added  []*Column
	out    [numPhases][]Statement
	// renamedColumns is set when a column was renamed: generation expressions that name the
	// column then change text without changing meaning, and the destination's own rename
	// already updated them.
	renamedColumns bool
	typed          bool
}

func (d *tableDiff) emit(phase int, st Statement) {
	d.out[phase] = append(d.out[phase], st)
}

// alter emits ALTER TABLE <dest> <action>, for actions that are idempotent by themselves.
func (d *tableDiff) alter(phase int, action string) {
	d.emit(phase, Statement{SQL: "ALTER TABLE " + d.dest + " " + action})
}

// guarded emits a statement with guards.
func (d *tableDiff) guarded(phase int, exists, missing *ObjectRef, sql string) {
	d.emit(phase, Statement{SQL: sql, OnlyIfExists: exists, OnlyIfMissing: missing})
}

// alterGuarded emits ALTER TABLE <dest> <action> with guards.
func (d *tableDiff) alterGuarded(phase int, exists, missing *ObjectRef, action string) {
	d.guarded(phase, exists, missing, "ALTER TABLE "+d.dest+" "+action)
}

// alterCol emits a change to an existing column, skipped when the column is missing.
func (d *tableDiff) alterCol(phase int, name, action string) {
	d.alterGuarded(phase, d.colRef(name), nil, action)
}

func (d *tableDiff) colRef(name string) *ObjectRef { return subRef(KindColumn, d.dest, name) }

func (d *tableDiff) conRef(name string) *ObjectRef { return subRef(KindConstraint, d.dest, name) }

func (d *tableDiff) idxRef(name string) *ObjectRef {
	return &ObjectRef{Kind: KindIndex, Name: d.qindex(name)}
}

func (d *tableDiff) page(format string, args ...any) {
	d.p.notice(d.post.QName, true, format, args...)
}

func (d *tableDiff) diff() {
	d.diffColumns()
	d.diffConstraints()
	d.diffIndexes()
	d.diffTriggers()
	d.diffPolicies()
	d.diffTableSettings()
	d.diffOwnership()
	d.diffSequenceOwnership()
	d.diffChildren()
}

func (d *tableDiff) excluded(name string) bool {
	_, ok := d.target.ExcludedColumns[name]
	return ok
}

func (d *tableDiff) reserved(name string) bool {
	_, ok := d.target.ReservedColumns[name]
	return ok
}

func columnsByAttnum(cols []Column) map[int16]*Column {
	m := make(map[int16]*Column, len(cols))
	for i := range cols {
		m[cols[i].Attnum] = &cols[i]
	}
	return m
}

func (d *tableDiff) diffColumns() {
	preBy, postBy := columnsByAttnum(d.pre.Columns), columnsByAttnum(d.post.Columns)
	all := maps.Clone(preBy)
	maps.Copy(all, postBy)

	var renames []columnRename
	var dropped []*Column
	var altered [][2]*Column
	// comments are local to each relation, so inherited columns and those of typed tables have
	// their own too
	var commented [][2]*Column
	for _, attnum := range slices.Sorted(maps.Keys(all)) {
		a, b := preBy[attnum], postBy[attnum]
		switch {
		case b == nil:
			if d.excluded(a.Name) || d.typed || a.Inherited {
				continue
			}
			if d.reserved(a.Name) {
				d.page("dropped column %s has the name of a PeerDB column on the destination; not applied", a.Name)
				continue
			}
			dropped = append(dropped, a)
		case a == nil:
			if d.excluded(b.Name) || d.typed || b.Inherited {
				continue
			}
			if d.reserved(b.Name) {
				d.page("added column %s has the name of a PeerDB column on the destination; not applied", b.Name)
				continue
			}
			d.added = append(d.added, b)
		default:
			exA, exB := d.excluded(a.Name), d.excluded(b.Name)
			if exA && exB {
				continue
			}
			if exA != exB {
				d.page("column %s was renamed to %s, across the mirror's excluded columns; not applied", a.Name, b.Name)
				continue
			}
			if d.reserved(a.Name) || d.reserved(b.Name) {
				d.page("column %s (renamed %s) has the name of a PeerDB column on the destination; not applied", a.Name, b.Name)
				continue
			}
			if d.typed || a.Inherited || b.Inherited {
				// the parent's or the type's DDL changes its definition, on the destination too;
				// only what the table may set itself is reproduced
				if a.Name == b.Name {
					d.alterDefaultAndNotNull(a, b, false)
					d.alterColumnSettings(a, b, a.Type != b.Type)
				}
				commented = append(commented, [2]*Column{a, b})
				continue
			}
			if a.Name != b.Name {
				renames = append(renames, columnRename{a.Name, b.Name})
			}
			altered = append(altered, [2]*Column{a, b})
			commented = append(commented, [2]*Column{a, b})
		}
	}
	d.renamedColumns = len(renames) > 0

	// A rename or an added column can take the name of a column that is dropped in the same
	// statement: drop those columns first.
	newNames := make(map[string]bool)
	for _, r := range renames {
		newNames[r.to] = true
	}
	for _, c := range d.added {
		newNames[c.Name] = true
	}
	for _, c := range dropped {
		if newNames[c.Name] {
			d.alter(phaseRename, "DROP COLUMN IF EXISTS "+qi(c.Name))
		} else {
			d.alter(phaseDropColumn, "DROP COLUMN IF EXISTS "+qi(c.Name))
		}
	}
	for _, r := range renameSteps(renames) {
		d.alterGuarded(phaseRename, d.colRef(r.from), d.colRef(r.to), "RENAME COLUMN "+qi(r.from)+" TO "+qi(r.to))
	}

	for _, ab := range altered {
		d.alterColumn(ab[0], ab[1])
	}
	for _, c := range d.added {
		d.addColumn(c)
	}
	// comments go by the post names, which the renames above (or the parent's or the type's
	// own) give the destination's columns
	for _, ab := range commented {
		if !eqPtr(ab[0].Comment, ab[1].Comment) {
			d.commentColumn(ab[1].Name, ab[1].Comment)
		}
	}
	for _, c := range d.added {
		if c.Comment != nil {
			d.commentColumn(c.Name, c.Comment)
		}
	}
}

type columnRename struct{ from, to string }

// renameSteps orders the column renames of one statement. Renames can swap names: when a target
// name is still in use, every rename goes through a temporary name. Each step runs only while its
// old name exists and its new name does not. A swap cannot be told apart from its result by names
// alone, so it is the one rename that is not idempotent.
func renameSteps(renames []columnRename) []columnRename {
	inUse := make(map[string]bool, len(renames))
	for _, r := range renames {
		inUse[r.from] = true
	}
	if !slices.ContainsFunc(renames, func(r columnRename) bool { return inUse[r.to] }) {
		return renames
	}
	steps := make([]columnRename, 0, 2*len(renames))
	for i, r := range renames {
		steps = append(steps, columnRename{r.from, "_peerdb_ddl_rename_" + strconv.Itoa(i)})
	}
	for i, r := range renames {
		steps = append(steps, columnRename{"_peerdb_ddl_rename_" + strconv.Itoa(i), r.to})
	}
	return steps
}

func (d *tableDiff) commentColumn(name string, comment *string) {
	d.guarded(phaseOther, d.colRef(name), nil,
		fmt.Sprintf("COMMENT ON COLUMN %s.%s IS %s", d.dest, qi(name), qlOrNull(comment)))
}

func identityClause(identity string) string {
	if identity == "a" {
		return "GENERATED ALWAYS"
	}
	return "GENERATED BY DEFAULT"
}

// storageNames are the SET STORAGE arguments; DEFAULT (the type's) needs Postgres 16+.
var storageNames = map[string]string{"p": "PLAIN", "e": "EXTERNAL", "m": "MAIN", "x": "EXTENDED"}

var compressionNames = map[string]string{"p": "pglz", "l": "lz4"}

// alterColumn reproduces property changes of a column (by its post name); every statement is
// skipped when the column is missing and is idempotent otherwise.
func (d *tableDiff) alterColumn(a, b *Column) {
	col := qi(b.Name)
	alter := func(action string) { d.alterCol(phaseAlterColumn, b.Name, "ALTER COLUMN "+col+" "+action) }
	typeChanged := a.Type != b.Type || !eqPtr(a.Collation, b.Collation)
	defaultChanged := !eqPtr(a.Default, b.Default)
	defaultDropped := false
	if typeChanged {
		if a.Default != nil && defaultChanged {
			// the old default may not cast to the new type
			alter("DROP DEFAULT")
			defaultDropped = true
		}
		action := "TYPE " + b.Type
		if b.Collation != nil {
			action += " COLLATE " + *b.Collation
		}
		if b.Generated == nil {
			action += " USING " + col + "::" + b.Type
		}
		alter(action)
	}
	if a.Identity != nil && b.Identity == nil {
		alter("DROP IDENTITY IF EXISTS")
	}
	d.alterDefaultAndNotNull(a, b, defaultDropped)
	d.alterColumnSettings(a, b, typeChanged)
	switch {
	case a.Identity == nil && b.Identity != nil:
		// ADD ... AS IDENTITY fails on a column that already is one
		d.alterGuarded(phaseAlterColumn, d.colRef(b.Name), subRef(KindIdentity, d.dest, b.Name),
			"ALTER COLUMN "+col+" ADD "+identityClause(*b.Identity)+" AS IDENTITY")
	case a.Identity != nil && b.Identity != nil && *a.Identity != *b.Identity:
		alter("SET " + identityClause(*b.Identity))
	}
	switch {
	case a.Generated != nil && b.Generated == nil:
		alter("DROP EXPRESSION IF EXISTS")
	case a.Generated == nil && b.Generated != nil:
		d.page("column %s became a generated column, which ALTER TABLE cannot do; not applied", b.Name)
	case a.Generated != nil && !eqPtr(a.GeneratedKind, b.GeneratedKind):
		d.page("generated column %s changed between stored and virtual; not applied", b.Name)
	case a.Generated != nil && *a.Generated != *b.Generated && !d.renamedColumns:
		// Postgres 17+ only: older destinations fail and page
		alter("SET EXPRESSION AS (" + *b.Generated + ")")
	}
}

// alterDefaultAndNotNull reproduces a column's default and NOT NULL; defaultDropped is set when
// the default was dropped already.
func (d *tableDiff) alterDefaultAndNotNull(a, b *Column, defaultDropped bool) {
	alter := func(action string) { d.alterCol(phaseAlterColumn, b.Name, "ALTER COLUMN "+qi(b.Name)+" "+action) }
	if !eqPtr(a.Default, b.Default) {
		if b.Default != nil {
			alter("SET DEFAULT " + *b.Default)
		} else if !defaultDropped && a.Default != nil {
			alter("DROP DEFAULT")
		}
	}
	if a.NotNull != b.NotNull {
		if b.NotNull {
			alter("SET NOT NULL")
		} else {
			alter("DROP NOT NULL")
		}
	}
}

// alterColumnSettings reproduces changes of the settings a column may have apart from its parent
// or type: storage, compression and statistics.
func (d *tableDiff) alterColumnSettings(a, b *Column, typeChanged bool) {
	alter := func(action string) { d.alterCol(phaseAlterColumn, b.Name, "ALTER COLUMN "+qi(b.Name)+" "+action) }
	// a type change resets storage and compression to the new type's defaults
	preStorage, preCompression := a.Storage, a.Compression
	if typeChanged {
		preStorage, preCompression = nil, nil
	}
	if !eqPtr(preStorage, b.Storage) {
		alter("SET STORAGE " + settingName(storageNames, b.Storage))
	}
	if !eqPtr(preCompression, b.Compression) {
		alter("SET COMPRESSION " + settingName(compressionNames, b.Compression))
	}
	if !eqPtr(a.Statistics, b.Statistics) {
		alter("SET STATISTICS " + statisticsValue(b.Statistics))
	}
}

// settingName is the SQL name of a storage or compression setting; nil is DEFAULT.
func settingName(names map[string]string, s *string) string {
	if s != nil {
		if name, ok := names[*s]; ok {
			return name
		}
	}
	return "DEFAULT"
}

func statisticsValue(s *int) string {
	if s == nil {
		return "-1"
	}
	return strconv.Itoa(*s)
}

// volatileDefault reports whether a column's default is not immutable, such as now(). Rows
// that predate an added column with one either read a value the source computed once
// (attmissingval, see fastDefault) or got values a rewrite computed per row.
func volatileDefault(c *Column) bool {
	return c.Generated == nil && c.Default != nil && !c.DefaultImmutable
}

// fastDefault reports whether rows that predate an added column read a value the source
// computed once from a volatile default: the destination must then store that value, not
// evaluate the default again.
func fastDefault(c *Column) bool {
	return volatileDefault(c) && c.MissingValue != nil
}

// addColumn adds a column unless the destination has one of that name.
func (d *tableDiff) addColumn(c *Column) {
	col := qi(c.Name)
	var b strings.Builder
	b.WriteString("ADD COLUMN " + col + " " + c.Type)
	if c.Collation != nil {
		b.WriteString(" COLLATE " + *c.Collation)
	}
	switch {
	case c.Generated != nil:
		kind := "STORED"
		if c.GeneratedKind != nil && *c.GeneratedKind == "v" {
			kind = "VIRTUAL"
		}
		b.WriteString(" GENERATED ALWAYS AS (" + *c.Generated + ") " + kind)
	case fastDefault(c):
		// existing rows get exactly the source's value; the real default is set right after
		b.WriteString(" DEFAULT " + ql(*c.MissingValue) + "::" + c.Type)
	case c.Default != nil:
		b.WriteString(" DEFAULT " + *c.Default)
	}
	if c.Identity != nil {
		b.WriteString(" " + identityClause(*c.Identity) + " AS IDENTITY")
	}
	if c.NotNull {
		b.WriteString(" NOT NULL")
	}
	d.alterGuarded(phaseAddColumn, nil, d.colRef(c.Name), b.String())
	alter := func(action string) { d.alterCol(phaseAddColumn, c.Name, "ALTER COLUMN "+col+" "+action) }
	if fastDefault(c) {
		alter("SET DEFAULT " + *c.Default)
	}
	if c.Storage != nil {
		alter("SET STORAGE " + settingName(storageNames, c.Storage))
	}
	if c.Compression != nil {
		alter("SET COMPRESSION " + settingName(compressionNames, c.Compression))
	}
	if c.Statistics != nil {
		alter("SET STATISTICS " + statisticsValue(c.Statistics))
	}
}

// rewriteLosesValues reports whether a table rewrite on the source computed values the
// destination cannot reproduce:
//   - an added identity column numbers existing rows in an order the destination may not share;
//   - an added column whose default is not immutable and was evaluated per row (no fast
//     default was stored, e.g. clock_timestamp() or nextval());
//   - a type change with USING, whose expression the captured state does not carry.
//
// Generated columns, immutable defaults (constants, also on domains, which force a rewrite)
// and fast defaults (see fastDefault) are reproduced exactly.
func (d *tableDiff) rewriteLosesValues(reason int) bool {
	if reason&RewriteDefaultValue != 0 {
		for _, c := range d.added {
			if c.Identity != nil {
				return true
			}
			if volatileDefault(c) && c.MissingValue == nil {
				return true
			}
		}
	}
	return reason&RewriteColumnRewrite != 0 && strings.Contains(strings.ToUpper(d.p.msg.Query), "USING")
}

// pairs matches pre and post entries by oid, then the remaining ones by name.
func pairs[T any](pre, post []*T, oid func(*T) OID, name func(*T) string) [][2]*T {
	var out [][2]*T
	usedPost := make(map[int]bool)
	matched := make(map[int]bool)
	for i, a := range pre {
		for j, b := range post {
			if !usedPost[j] && oid(a) == oid(b) {
				out = append(out, [2]*T{a, b})
				usedPost[j], matched[i] = true, true
				break
			}
		}
	}
	for i, a := range pre {
		if matched[i] {
			continue
		}
		found := false
		for j, b := range post {
			if !usedPost[j] && name(a) == name(b) {
				out = append(out, [2]*T{a, b})
				usedPost[j], found = true, true
				break
			}
		}
		if !found {
			out = append(out, [2]*T{a, nil})
		}
	}
	for j, b := range post {
		if !usedPost[j] {
			out = append(out, [2]*T{nil, b})
		}
	}
	slices.SortStableFunc(out, func(x, y [2]*T) int {
		return strings.Compare(pairName(x, name), pairName(y, name))
	})
	return out
}

func pairName[T any](x [2]*T, name func(*T) string) string {
	if x[1] != nil {
		return name(x[1])
	}
	return name(x[0])
}

func filterPtrs[T any](items []T, keep func(*T) bool) []*T {
	var out []*T
	for i := range items {
		if keep(&items[i]) {
			out = append(out, &items[i])
		}
	}
	return out
}

// constraintRank orders constraint creation so that keys exist before foreign keys use them.
var constraintRank = map[string]int{"p": 0, "u": 1, "x": 2, "c": 3, "f": 4}

// keepConstraint selects the constraints the table's own DDL manages: not inherited ones, nor
// constraint triggers.
func keepConstraint(c *Constraint) bool { return c.IsLocal && c.InheritedFrom == nil && c.Type != "t" }

func constraintPairs(pre, post *TableState) [][2]*Constraint {
	return pairs(filterPtrs(pre.Constraints, keepConstraint), filterPtrs(post.Constraints, keepConstraint),
		func(c *Constraint) OID { return c.OID }, func(c *Constraint) string { return c.Name })
}

// constraintRecreated reports whether a constraint is dropped and added again, rather than
// changed in place.
func constraintRecreated(a, b *Constraint) bool {
	return a.OID != b.OID && stripNotValid(a.Def) != stripNotValid(b.Def)
}

func byConstraintRank(x, y *Constraint) int { return constraintRank[x.Type] - constraintRank[y.Type] }

func (d *tableDiff) diffConstraints() {
	var creates []*Constraint
	for _, ab := range constraintPairs(d.pre, d.post) {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.alter(phaseDrop, "DROP CONSTRAINT IF EXISTS "+qi(a.Name))
		case a == nil:
			creates = append(creates, b)
		case constraintRecreated(a, b):
			d.alter(phaseDrop, "DROP CONSTRAINT IF EXISTS "+qi(a.Name))
			creates = append(creates, b)
		default:
			// The same oid with another definition is a change Postgres made itself (a table or
			// column it references was renamed), which the destination makes too: only renames,
			// validation and deferrability are reproduced. A new oid with the same definition
			// is a rebuild (e.g. by ALTER COLUMN TYPE): nothing to do.
			if a.Name != b.Name {
				d.alterGuarded(phaseRename, d.conRef(a.Name), d.conRef(b.Name),
					"RENAME CONSTRAINT "+qi(a.Name)+" TO "+qi(b.Name))
			}
			if !a.Validated && b.Validated {
				d.alterGuarded(phaseCreate, d.conRef(b.Name), nil, "VALIDATE CONSTRAINT "+qi(b.Name))
			}
			if a.Deferrable != b.Deferrable || a.Deferred != b.Deferred {
				d.alterGuarded(phaseCreate, d.conRef(b.Name), nil,
					"ALTER CONSTRAINT "+qi(b.Name)+" "+deferrability(b))
			}
			if !eqPtr(a.Comment, b.Comment) {
				d.commentConstraint(b.Name, b.Comment)
			}
		}
	}
	slices.SortStableFunc(creates, byConstraintRank)
	for _, c := range creates {
		d.alterGuarded(phaseCreate, nil, d.conRef(c.Name), "ADD CONSTRAINT "+qi(c.Name)+" "+c.Def)
		if c.Comment != nil {
			d.commentConstraint(c.Name, c.Comment)
		}
	}
}

func (d *tableDiff) commentConstraint(name string, comment *string) {
	d.guarded(phaseOther, d.conRef(name), nil,
		fmt.Sprintf("COMMENT ON CONSTRAINT %s ON %s IS %s", qi(name), d.dest, qlOrNull(comment)))
}

func deferrability(c *Constraint) string {
	switch {
	case !c.Deferrable:
		return "NOT DEFERRABLE"
	case c.Deferred:
		return "DEFERRABLE INITIALLY DEFERRED"
	default:
		return "DEFERRABLE INITIALLY IMMEDIATE"
	}
}

func indexKey(x *Index) string {
	unique := ""
	if x.Unique {
		unique = "UNIQUE "
	}
	if x.Using != nil {
		return unique + *x.Using
	}
	return unique + x.Def
}

func (d *tableDiff) qindex(name string) string {
	return common.QualifiedTable{Namespace: d.target.Destination.Namespace, Table: name}.String()
}

// keepIndex selects the indexes the table's own DDL manages: valid ones that back no
// constraint and are not partitions of an index on a parent.
func keepIndex(x *Index) bool { return x.ConstraintOID == nil && x.Valid && x.ParentIndexOID == nil }

func indexPairs(pre, post *TableState) [][2]*Index {
	return pairs(filterPtrs(pre.Indexes, keepIndex), filterPtrs(post.Indexes, keepIndex),
		func(x *Index) OID { return x.OID }, func(x *Index) string { return x.Name })
}

// indexRecreated reports whether an index is dropped and created again, rather than changed in
// place.
func indexRecreated(a, b *Index) bool { return a.OID != b.OID && indexKey(a) != indexKey(b) }

func (d *tableDiff) diffIndexes() {
	for _, ab := range indexPairs(d.pre, d.post) {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.emit(phaseDrop, Statement{SQL: "DROP INDEX IF EXISTS " + d.qindex(a.Name)})
		case a == nil:
			d.createIndex(b)
		case indexRecreated(a, b):
			d.emit(phaseDrop, Statement{SQL: "DROP INDEX IF EXISTS " + d.qindex(a.Name)})
			d.createIndex(b)
		default:
			// The same oid with another definition is a change Postgres made itself (a column
			// was renamed), which the destination makes too; the same name and definition with a
			// new oid is REINDEX CONCURRENTLY or a rebuild. Only renames are reproduced.
			if a.Name != b.Name {
				d.guarded(phaseRename, d.idxRef(a.Name), d.idxRef(b.Name),
					"ALTER INDEX "+d.qindex(a.Name)+" RENAME TO "+qi(b.Name))
			}
			if !eqPtr(a.Comment, b.Comment) {
				d.commentIndex(b.Name, b.Comment)
			}
		}
	}
}

func (d *tableDiff) createIndex(x *Index) {
	if x.Using == nil {
		d.page("cannot rebuild index %s for the destination table from its definition: %s", x.Name, x.Def)
		return
	}
	unique := ""
	if x.Unique {
		unique = "UNIQUE "
	}
	d.emit(phaseCreate, Statement{
		SQL: "CREATE " + unique + "INDEX IF NOT EXISTS " + qi(x.Name) + " ON " + d.dest + " USING " + *x.Using,
	})
	if x.Comment != nil {
		d.commentIndex(x.Name, x.Comment)
	}
}

func (d *tableDiff) commentIndex(name string, comment *string) {
	d.guarded(phaseOther, d.idxRef(name), nil, "COMMENT ON INDEX "+d.qindex(name)+" IS "+qlOrNull(comment))
}

// diffChildren reproduces partitions and inheritance children joining and leaving the table. The
// destination has them under their source names; one that left is named by the stored list.
func (d *tableDiff) diffChildren() {
	inPre := make(map[OID]bool, len(d.pre.Children))
	for _, c := range d.pre.Children {
		inPre[c.OID] = true
	}
	inPost := make(map[OID]bool, len(d.post.Children))
	for _, c := range d.post.Children {
		inPost[c.OID] = true
	}
	member := func(child string) *ObjectRef { return &ObjectRef{Kind: KindPartition, Parent: d.dest, Name: child} }
	for _, c := range d.pre.Children {
		if inPost[c.OID] {
			continue
		}
		child := common.QualifiedTable{Namespace: c.Schema, Table: c.Name}.String()
		switch {
		case d.p.droppedTable(c.OID):
			d.guarded(phaseChildren, member(child), nil, "DROP TABLE IF EXISTS "+child)
		case c.Bound != nil:
			d.guarded(phaseChildren, member(child), nil, "ALTER TABLE "+d.dest+" DETACH PARTITION "+child)
		default:
			d.guarded(phaseChildren, member(child), nil, "ALTER TABLE "+child+" NO INHERIT "+d.dest)
		}
	}
	for _, c := range d.post.Children {
		if inPre[c.OID] {
			continue
		}
		child := common.QualifiedTable{Namespace: c.Schema, Table: c.Name}.String()
		var create, attach string
		if c.Bound != nil {
			create = "CREATE TABLE IF NOT EXISTS " + child + " PARTITION OF " + d.dest + " " + *c.Bound
			if state := d.p.postState(c.OID); state != nil && state.PartitionKey != nil {
				create += " PARTITION BY " + *state.PartitionKey
			}
			attach = "ALTER TABLE " + d.dest + " ATTACH PARTITION " + child + " " + *c.Bound
		} else {
			create = "CREATE TABLE IF NOT EXISTS " + child + " () INHERITS (" + d.dest + ")"
			attach = "ALTER TABLE " + child + " INHERIT " + d.dest
		}
		d.emit(phaseChildren, Statement{SQL: create})
		d.guarded(phaseChildren, nil, member(child), attach)
		if !d.p.createdTable(c.OID) {
			d.page("%s joined %s with the rows it already had, which were not replicated; resync %s",
				child, d.post.QName, d.post.QName)
		}
	}
}

// droppedTable reports whether the message dropped the table.
func (p *planner) droppedTable(oid OID) bool {
	return slices.ContainsFunc(p.msg.Dropped, func(o DroppedObject) bool { return o.ObjID == oid && o.ObjectType == "table" }) ||
		slices.ContainsFunc(p.msg.Tables, func(tc TableChange) bool { return tc.OID == oid && tc.Post == nil })
}

// createdTable reports whether the message created the table.
func (p *planner) createdTable(oid OID) bool {
	return slices.ContainsFunc(p.msg.Commands, func(c Command) bool {
		return c.ObjID != nil && *c.ObjID == oid && c.CommandTag == "CREATE TABLE"
	})
}

func (p *planner) postState(oid OID) *TableState {
	for _, tc := range p.msg.Tables {
		if tc.OID == oid {
			return tc.Post
		}
	}
	return nil
}
