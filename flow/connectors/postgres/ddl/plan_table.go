package ddl

import (
	"slices"
	"strconv"
	"strings"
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
	numPhases
)

const rewriteNotice = "values recomputed by a table rewrite on the source are not replicated; resync this table"

func (p *planner) planMirroredTable(tc *TableChange, target Target) {
	if tc.Post == nil {
		object := ""
		if tc.Pre != nil {
			object = tc.Pre.QName
		}
		p.notice(object, true, "mirrored table dropped on source; destination table %s left in place", target.DestinationTable)
		return
	}
	post := tc.Post
	p.deps.add(&post.DependsOn, post.QName)
	if tc.Pre == nil {
		p.notice(post.QName, false,
			"PeerDB has no stored state of %s, so only its dependencies are ensured; the destination table is verified as is",
			post.QName)
		if tc.Rewritten != nil {
			p.notice(post.QName, true, "%s", rewriteNotice)
		}
		return
	}
	if tc.Pre.QName != post.QName {
		// the mirror maps tables by name, so the destination table keeps its own
		p.notice(post.QName, false,
			"%s was renamed or moved to %s on the source; the destination table %s keeps its name",
			tc.Pre.QName, post.QName, target.DestinationTable)
	}
	d := &tableDiff{
		p:          p,
		pre:        tc.Pre,
		post:       post,
		target:     target,
		dest:       target.DestinationTable,
		destSchema: schemaPrefix(target.DestinationTable),
	}
	d.diff()
	if tc.Rewritten != nil && d.rewriteLosesValues(*tc.Rewritten) {
		p.notice(post.QName, true, "%s", rewriteNotice)
	}
	for _, phase := range d.out {
		p.tables = append(p.tables, phase...)
	}
}

type tableDiff struct {
	p          *planner
	pre        *TableState
	post       *TableState
	dest       string
	destSchema string
	target     Target
	added      []*Column
	altered    [][2]*Column // pre and post of the columns that stay
	out        [numPhases][]Statement
	// renamedColumns is set when a column was renamed: generation expressions that name the
	// column then change text without changing meaning, and the destination's own rename
	// already updated them.
	renamedColumns bool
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
	d.diffComments()
	d.diffTriggers()
	d.diffPolicies()
	d.diffTableSettings()
	d.diffOwnership()
	d.diffSequenceOwnership()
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
	attnums := sortedKeys(preBy)
	for _, attnum := range sortedKeys(postBy) {
		if _, ok := preBy[attnum]; !ok {
			attnums = append(attnums, attnum)
		}
	}
	slices.Sort(attnums)

	type rename struct{ from, to string }
	var renames []rename
	var dropped []*Column
	var altered [][2]*Column
	for _, attnum := range attnums {
		a, b := preBy[attnum], postBy[attnum]
		switch {
		case b == nil:
			if d.excluded(a.Name) {
				continue
			}
			if d.reserved(a.Name) {
				d.page("dropped column %s has the name of a PeerDB column on the destination; not applied", a.Name)
				continue
			}
			dropped = append(dropped, a)
		case a == nil:
			if d.excluded(b.Name) {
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
			if a.Name != b.Name {
				renames = append(renames, rename{a.Name, b.Name})
			}
			altered = append(altered, [2]*Column{a, b})
		}
	}
	d.renamedColumns = len(renames) > 0
	d.altered = altered

	// A rename or an added column can take the name of a column that is dropped in the same
	// statement, and renames can swap names: drop those columns first, and rename through
	// temporary names when a target name is still in use. Each rename runs only while its old
	// name exists and its new name does not. A swap cannot be told apart from its result by
	// names alone, so it is the one rename that is not idempotent.
	newNames := make(map[string]bool)
	for _, r := range renames {
		newNames[r.to] = true
	}
	for _, c := range d.added {
		newNames[c.Name] = true
	}
	inUse := make(map[string]bool)
	for _, c := range dropped {
		if newNames[c.Name] {
			d.alter(phaseRename, "DROP COLUMN IF EXISTS "+qi(c.Name))
		} else {
			d.alter(phaseDropColumn, "DROP COLUMN IF EXISTS "+qi(c.Name))
		}
	}
	for _, r := range renames {
		inUse[r.from] = true
	}
	swap := false
	for _, r := range renames {
		if inUse[r.to] {
			swap = true
		}
	}
	renameColumn := func(from, to string) {
		d.alterGuarded(phaseRename, d.colRef(from), d.colRef(to), "RENAME COLUMN "+qi(from)+" TO "+qi(to))
	}
	for i, r := range renames {
		if swap {
			tmp := "_peerdb_ddl_rename_" + strconv.Itoa(i)
			renameColumn(r.from, tmp)
			renames[i].from = tmp
		}
	}
	for _, r := range renames {
		renameColumn(r.from, r.to)
	}

	for _, ab := range altered {
		d.alterColumn(ab[0], ab[1])
	}
	for _, c := range d.added {
		d.addColumn(c)
	}
}

func identityClause(identity string) string {
	if identity == "a" {
		return "GENERATED ALWAYS"
	}
	return "GENERATED BY DEFAULT"
}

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
	if defaultChanged {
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
	// a type change resets storage and compression to the new type's defaults
	preStorage, preCompression := a.Storage, a.Compression
	if typeChanged {
		preStorage, preCompression = nil, nil
	}
	if !eqPtr(preStorage, b.Storage) {
		alter("SET STORAGE " + storageName(b.Storage))
	}
	if !eqPtr(preCompression, b.Compression) {
		alter("SET COMPRESSION " + compressionName(b.Compression))
	}
	if !eqPtr(a.Statistics, b.Statistics) {
		alter("SET STATISTICS " + statisticsValue(b.Statistics))
	}
}

// storageName is the SET STORAGE argument; DEFAULT (the type's) needs Postgres 16+.
func storageName(s *string) string {
	if s == nil {
		return "DEFAULT"
	}
	if name, ok := storageNames[*s]; ok {
		return name
	}
	return "DEFAULT"
}

func compressionName(s *string) string {
	if s == nil {
		return "DEFAULT"
	}
	if name, ok := compressionNames[*s]; ok {
		return name
	}
	return "DEFAULT"
}

func statisticsValue(s *int) string {
	if s == nil {
		return "-1"
	}
	return strconv.Itoa(*s)
}

// fastDefault reports whether rows that predate an added column read a value the source
// computed once (attmissingval) from a default that is not immutable, such as now(): the
// destination must then store that value, not evaluate the default again.
func fastDefault(c *Column) bool {
	return c.Generated == nil && c.Default != nil && !c.DefaultImmutable && c.MissingValue != nil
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
		alter("SET STORAGE " + storageName(c.Storage))
	}
	if c.Compression != nil {
		alter("SET COMPRESSION " + compressionName(c.Compression))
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
			if c.Generated == nil && c.Default != nil && !c.DefaultImmutable && c.MissingValue == nil {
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
		}
	}
	slices.SortStableFunc(creates, byConstraintRank)
	for _, c := range creates {
		d.alterGuarded(phaseCreate, nil, d.conRef(c.Name), "ADD CONSTRAINT "+qi(c.Name)+" "+c.Def)
	}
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
	return d.destSchema + qi(name)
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
}
