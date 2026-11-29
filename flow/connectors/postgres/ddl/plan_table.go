package ddl

import (
	"fmt"
	"regexp"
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
			"no earlier state of %s was captured, so only its dependencies are ensured; the destination table is verified as is",
			post.QName)
		if tc.Rewritten != nil {
			p.notice(post.QName, true, "%s", rewriteNotice)
		}
		return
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
	out        [numPhases][]Statement
	// renamedColumns is set when a column was renamed: definitions that name the column (index,
	// constraint, trigger, policy, generation expressions) then change text without changing
	// meaning, and the destination's own rename already updated them.
	renamedColumns bool
}

func (d *tableDiff) emit(phase int, st Statement) {
	d.out[phase] = append(d.out[phase], st)
}

func (d *tableDiff) alter(phase int, format string, args ...any) {
	d.emit(phase, stmt("ALTER TABLE "+d.dest+" "+format, args...))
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

	// A rename or an added column can take the name of a column that is dropped in the same
	// statement, and renames can swap names: drop those columns first, and rename through
	// temporary names when a target name is still in use.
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
			d.alter(phaseRename, "DROP COLUMN %s", qi(c.Name))
		} else {
			d.alter(phaseDropColumn, "DROP COLUMN %s", qi(c.Name))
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
	for i, r := range renames {
		if swap {
			tmp := "_peerdb_ddl_rename_" + strconv.Itoa(i)
			d.alter(phaseRename, "RENAME COLUMN %s TO %s", qi(r.from), qi(tmp))
			renames[i].from = tmp
		}
	}
	for _, r := range renames {
		d.alter(phaseRename, "RENAME COLUMN %s TO %s", qi(r.from), qi(r.to))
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

func (d *tableDiff) alterColumn(a, b *Column) {
	col := qi(b.Name)
	typeChanged := a.Type != b.Type || !eqPtr(a.Collation, b.Collation)
	defaultChanged := !eqPtr(a.Default, b.Default)
	defaultDropped := false
	if typeChanged {
		if a.Default != nil && defaultChanged {
			// the old default may not cast to the new type
			d.alter(phaseAlterColumn, "ALTER COLUMN %s DROP DEFAULT", col)
			defaultDropped = true
		}
		sql := fmt.Sprintf("ALTER COLUMN %s TYPE %s", col, b.Type)
		if b.Collation != nil {
			sql += " COLLATE " + *b.Collation
		}
		if b.Generated == nil {
			sql += fmt.Sprintf(" USING %s::%s", col, b.Type)
		}
		d.alter(phaseAlterColumn, "%s", sql)
	}
	if a.Identity != nil && b.Identity == nil {
		d.alter(phaseAlterColumn, "ALTER COLUMN %s DROP IDENTITY IF EXISTS", col)
	}
	if defaultChanged {
		if b.Default != nil {
			d.alter(phaseAlterColumn, "ALTER COLUMN %s SET DEFAULT %s", col, *b.Default)
		} else if !defaultDropped && a.Default != nil {
			d.alter(phaseAlterColumn, "ALTER COLUMN %s DROP DEFAULT", col)
		}
	}
	if a.NotNull != b.NotNull {
		if b.NotNull {
			d.alter(phaseAlterColumn, "ALTER COLUMN %s SET NOT NULL", col)
		} else {
			d.alter(phaseAlterColumn, "ALTER COLUMN %s DROP NOT NULL", col)
		}
	}
	switch {
	case a.Identity == nil && b.Identity != nil:
		d.alter(phaseAlterColumn, "ALTER COLUMN %s ADD %s AS IDENTITY", col, identityClause(*b.Identity))
	case a.Identity != nil && b.Identity != nil && *a.Identity != *b.Identity:
		d.alter(phaseAlterColumn, "ALTER COLUMN %s SET %s", col, identityClause(*b.Identity))
	}
	switch {
	case a.Generated != nil && b.Generated == nil:
		d.alter(phaseAlterColumn, "ALTER COLUMN %s DROP EXPRESSION", col)
	case a.Generated == nil && b.Generated != nil:
		d.page("column %s became a generated column, which ALTER TABLE cannot do; not applied", b.Name)
	case a.Generated != nil && !eqPtr(a.GeneratedKind, b.GeneratedKind):
		d.page("generated column %s changed between stored and virtual; not applied", b.Name)
	case a.Generated != nil && *a.Generated != *b.Generated && !d.renamedColumns:
		// Postgres 17+ only: older destinations fail and page
		d.alter(phaseAlterColumn, "ALTER COLUMN %s SET EXPRESSION AS (%s)", col, *b.Generated)
	}
	// a type change resets storage and compression to the new type's defaults
	preStorage, preCompression := a.Storage, a.Compression
	if typeChanged {
		preStorage, preCompression = nil, nil
	}
	if !eqPtr(preStorage, b.Storage) {
		d.alter(phaseAlterColumn, "ALTER COLUMN %s SET STORAGE %s", col, storageName(b.Storage))
	}
	if !eqPtr(preCompression, b.Compression) {
		d.alter(phaseAlterColumn, "ALTER COLUMN %s SET COMPRESSION %s", col, compressionName(b.Compression))
	}
	if !eqPtr(a.Statistics, b.Statistics) {
		d.alter(phaseAlterColumn, "ALTER COLUMN %s SET STATISTICS %s", col, statisticsValue(b.Statistics))
	}
	if !eqPtr(a.Comment, b.Comment) {
		d.emit(phaseOther, stmt("COMMENT ON COLUMN %s.%s IS %s", d.dest, col, qlOrNull(b.Comment)))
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

func (d *tableDiff) addColumn(c *Column) {
	col := qi(c.Name)
	var b strings.Builder
	fmt.Fprintf(&b, "ADD COLUMN %s %s", col, c.Type)
	if c.Collation != nil {
		b.WriteString(" COLLATE " + *c.Collation)
	}
	switch {
	case c.Generated != nil:
		kind := "STORED"
		if c.GeneratedKind != nil && *c.GeneratedKind == "v" {
			kind = "VIRTUAL"
		}
		fmt.Fprintf(&b, " GENERATED ALWAYS AS (%s) %s", *c.Generated, kind)
	case c.Default != nil:
		b.WriteString(" DEFAULT " + *c.Default)
	}
	if c.Identity != nil {
		b.WriteString(" " + identityClause(*c.Identity) + " AS IDENTITY")
	}
	if c.NotNull {
		b.WriteString(" NOT NULL")
	}
	d.alter(phaseAddColumn, "%s", b.String())
	if c.Storage != nil {
		d.alter(phaseAddColumn, "ALTER COLUMN %s SET STORAGE %s", col, storageName(c.Storage))
	}
	if c.Compression != nil {
		d.alter(phaseAddColumn, "ALTER COLUMN %s SET COMPRESSION %s", col, compressionName(c.Compression))
	}
	if c.Statistics != nil {
		d.alter(phaseAddColumn, "ALTER COLUMN %s SET STATISTICS %s", col, statisticsValue(c.Statistics))
	}
	if c.Comment != nil {
		d.emit(phaseOther, stmt("COMMENT ON COLUMN %s.%s IS %s", d.dest, col, ql(*c.Comment)))
	}
}

func (d *tableDiff) rewriteLosesValues(reason int) bool {
	if reason&RewriteDefaultValue != 0 {
		for _, c := range d.added {
			if c.Default != nil || c.Identity != nil || c.Generated != nil {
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

func (d *tableDiff) diffConstraints() {
	keep := func(c *Constraint) bool { return c.IsLocal && c.InheritedFrom == nil && c.Type != "t" }
	ps := pairs(filterPtrs(d.pre.Constraints, keep), filterPtrs(d.post.Constraints, keep),
		func(c *Constraint) OID { return c.OID }, func(c *Constraint) string { return c.Name })
	var creates []*Constraint
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.alter(phaseDrop, "DROP CONSTRAINT IF EXISTS %s", qi(a.Name))
		case a == nil:
			creates = append(creates, b)
		case stripNotValid(a.Def) != stripNotValid(b.Def) && !(a.OID == b.OID && d.renamedColumns):
			d.alter(phaseDrop, "DROP CONSTRAINT IF EXISTS %s", qi(a.Name))
			creates = append(creates, b)
		default:
			if a.Name != b.Name {
				d.alter(phaseRename, "RENAME CONSTRAINT %s TO %s", qi(a.Name), qi(b.Name))
			}
			if !a.Validated && b.Validated {
				d.alter(phaseCreate, "VALIDATE CONSTRAINT %s", qi(b.Name))
			}
			if !eqPtr(a.Comment, b.Comment) {
				d.emit(phaseOther, stmt("COMMENT ON CONSTRAINT %s ON %s IS %s", qi(b.Name), d.dest, qlOrNull(b.Comment)))
			}
		}
	}
	slices.SortStableFunc(creates, func(x, y *Constraint) int { return constraintRank[x.Type] - constraintRank[y.Type] })
	for _, c := range creates {
		d.alter(phaseCreate, "ADD CONSTRAINT %s %s", qi(c.Name), c.Def)
		if c.Comment != nil {
			d.emit(phaseOther, stmt("COMMENT ON CONSTRAINT %s ON %s IS %s", qi(c.Name), d.dest, ql(*c.Comment)))
		}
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

func (d *tableDiff) diffIndexes() {
	keep := func(x *Index) bool { return x.ConstraintOID == nil && x.Valid && x.ParentIndexOID == nil }
	ps := pairs(filterPtrs(d.pre.Indexes, keep), filterPtrs(d.post.Indexes, keep),
		func(x *Index) OID { return x.OID }, func(x *Index) string { return x.Name })
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.emit(phaseDrop, stmt("DROP INDEX IF EXISTS %s", d.qindex(a.Name)))
		case a == nil:
			d.createIndex(b)
		case indexKey(a) != indexKey(b) && !(a.OID == b.OID && d.renamedColumns):
			d.emit(phaseDrop, stmt("DROP INDEX IF EXISTS %s", d.qindex(a.Name)))
			d.createIndex(b)
		default:
			// same name and definition with a new oid is REINDEX CONCURRENTLY: nothing to do
			if a.Name != b.Name {
				d.emit(phaseRename, stmt("ALTER INDEX %s RENAME TO %s", d.qindex(a.Name), qi(b.Name)))
			}
			if !eqPtr(a.Comment, b.Comment) {
				d.emit(phaseOther, stmt("COMMENT ON INDEX %s IS %s", d.qindex(b.Name), qlOrNull(b.Comment)))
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
	d.emit(phaseCreate, stmt("CREATE %sINDEX %s ON %s USING %s", unique, qi(x.Name), d.dest, *x.Using))
	if x.Comment != nil {
		d.emit(phaseOther, stmt("COMMENT ON INDEX %s IS %s", d.qindex(x.Name), ql(*x.Comment)))
	}
}

// normTriggerDef makes trigger definitions comparable across renames of the trigger and of the
// table.
func normTriggerDef(def, name, qname string) string {
	for _, form := range []string{qi(name), name} {
		if s, ok := strings.CutPrefix(def, "CREATE TRIGGER "+form+" "); ok {
			def = "CREATE TRIGGER ? " + s
			break
		}
		if s, ok := strings.CutPrefix(def, "CREATE CONSTRAINT TRIGGER "+form+" "); ok {
			def = "CREATE CONSTRAINT TRIGGER ? " + s
			break
		}
	}
	return strings.Replace(def, " ON "+qname+" ", " ON ? ", 1)
}

var triggerEnable = map[string]string{"O": "ENABLE", "D": "DISABLE", "R": "ENABLE REPLICA", "A": "ENABLE ALWAYS"}

func (d *tableDiff) diffTriggers() {
	keep := func(t *Trigger) bool { return t.InheritedFrom == nil }
	ps := pairs(filterPtrs(d.pre.Triggers, keep), filterPtrs(d.post.Triggers, keep),
		func(t *Trigger) OID { return t.OID }, func(t *Trigger) string { return t.Name })
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.emit(phaseDrop, stmt("DROP TRIGGER IF EXISTS %s ON %s", qi(a.Name), d.dest))
		case a == nil:
			d.createTrigger(b)
		case normTriggerDef(a.Def, a.Name, d.pre.QName) != normTriggerDef(b.Def, b.Name, d.post.QName) &&
			!(a.OID == b.OID && d.renamedColumns):
			d.emit(phaseDrop, stmt("DROP TRIGGER IF EXISTS %s ON %s", qi(a.Name), d.dest))
			d.createTrigger(b)
		default:
			if a.Name != b.Name {
				d.emit(phaseOther, stmt("ALTER TRIGGER %s ON %s RENAME TO %s", qi(a.Name), d.dest, qi(b.Name)))
			}
			if a.Enabled != b.Enabled {
				d.enableTrigger(b)
			}
		}
	}
}

func (d *tableDiff) createTrigger(t *Trigger) {
	on := " ON " + d.post.QName + " "
	if !strings.Contains(t.Def, on) {
		d.page("cannot find the table in the definition of trigger %s: %s", t.Name, t.Def)
		return
	}
	d.emit(phaseOther, stmt("%s", strings.Replace(t.Def, on, " ON "+d.dest+" ", 1)))
	if t.Enabled != "O" {
		d.enableTrigger(t)
	}
}

func (d *tableDiff) enableTrigger(t *Trigger) {
	if kw, ok := triggerEnable[t.Enabled]; ok {
		d.alter(phaseOther, "%s TRIGGER %s", kw, qi(t.Name))
	}
}

var policyCommands = map[string]string{"r": "SELECT", "a": "INSERT", "w": "UPDATE", "d": "DELETE", "*": "ALL"}

func policyBody(x *Policy) string {
	return fmt.Sprintf("%v|%s|%v|%s|%s", x.Permissive, x.Cmd, x.Roles, deref(x.Using), deref(x.WithCheck))
}

func deref(s *string) string {
	if s == nil {
		return "\x00"
	}
	return *s
}

func (d *tableDiff) diffPolicies() {
	all := func(*Policy) bool { return true }
	ps := pairs(filterPtrs(d.pre.Policies, all), filterPtrs(d.post.Policies, all),
		func(x *Policy) OID { return x.OID }, func(x *Policy) string { return x.Name })
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.emit(phaseDrop, stmt("DROP POLICY IF EXISTS %s ON %s", qi(a.Name), d.dest))
		case a == nil:
			d.createPolicy(b)
		case policyBody(a) != policyBody(b) && !(a.OID == b.OID && d.renamedColumns):
			d.emit(phaseDrop, stmt("DROP POLICY IF EXISTS %s ON %s", qi(a.Name), d.dest))
			d.createPolicy(b)
		case a.Name != b.Name:
			d.emit(phaseOther, stmt("ALTER POLICY %s ON %s RENAME TO %s", qi(a.Name), d.dest, qi(b.Name)))
		}
	}
}

func (d *tableDiff) createPolicy(x *Policy) {
	kind := "PERMISSIVE"
	if !x.Permissive {
		kind = "RESTRICTIVE"
	}
	cmd, ok := policyCommands[x.Cmd]
	if !ok {
		d.page("policy %s has unknown command %q; not applied", x.Name, x.Cmd)
		return
	}
	var roles, required []string
	for _, r := range x.Roles {
		if r == "public" {
			roles = append(roles, "PUBLIC")
		} else {
			roles = append(roles, qi(r))
			required = append(required, r)
		}
	}
	if len(roles) == 0 {
		roles = []string{"PUBLIC"}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE POLICY %s ON %s AS %s FOR %s TO %s", qi(x.Name), d.dest, kind, cmd, strings.Join(roles, ", "))
	if x.Using != nil {
		fmt.Fprintf(&b, " USING (%s)", *x.Using)
	}
	if x.WithCheck != nil {
		fmt.Fprintf(&b, " WITH CHECK (%s)", *x.WithCheck)
	}
	d.emit(phaseOther, Statement{SQL: b.String(), RequiresRoles: required})
}

var reloptionKey = regexp.MustCompile(`^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$`)

type reloption struct{ key, value string }

// parseReloptions splits "key=value" reloptions, keeping their order.
func parseReloptions(opts []string) []reloption {
	out := make([]reloption, 0, len(opts))
	for _, o := range opts {
		k, v, _ := strings.Cut(o, "=")
		out = append(out, reloption{k, v})
	}
	return out
}

// reloptionsSQL renders reloptions for SET (...) or WITH (...), or "" if there are none. Keys
// that are not plain (possibly namespaced) identifiers are reported and skipped.
func (p *planner) reloptionsSQL(object string, opts []reloption) string {
	var parts []string
	for _, o := range opts {
		if !reloptionKey.MatchString(o.key) {
			p.notice(object, true, "storage parameter %q cannot be replicated; not applied", o.key)
			continue
		}
		parts = append(parts, o.key+"="+ql(o.value))
	}
	return strings.Join(parts, ", ")
}

func replicaIdentityIndex(t *TableState) string {
	for _, x := range t.Indexes {
		if x.ReplicaIdentity {
			return x.Name
		}
	}
	return ""
}

// diffSequenceOwnership reproduces ALTER SEQUENCE ... OWNED BY for the (non-identity) sequences
// the table's defaults use. A standalone ALTER SEQUENCE message does not carry the table, so
// this runs when the next message on the table shows the ownership changed.
func (d *tableDiff) diffSequenceOwnership() {
	owner := func(q *SequenceState) (int16, bool) {
		if q.OwnedBy == nil || q.OwnedBy.TableOID != d.post.OID {
			return 0, false
		}
		return q.OwnedBy.Attnum, true
	}
	preOwner := make(map[OID]*SequenceState)
	for i := range d.pre.DependsOn.Sequences {
		preOwner[d.pre.DependsOn.Sequences[i].OID] = &d.pre.DependsOn.Sequences[i]
	}
	cols := columnsByAttnum(d.post.Columns)
	for i := range d.post.DependsOn.Sequences {
		q := &d.post.DependsOn.Sequences[i]
		if q.Identity {
			continue
		}
		attnum, owned := owner(q)
		var preAttnum int16
		preOwned := false
		if p, ok := preOwner[q.OID]; ok {
			preAttnum, preOwned = owner(p)
		}
		if owned == preOwned && attnum == preAttnum {
			continue
		}
		if !owned {
			d.emit(phaseOther, Statement{
				SQL:          fmt.Sprintf("ALTER SEQUENCE %s OWNED BY NONE", q.QName),
				OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
			})
			continue
		}
		col, ok := cols[attnum]
		if !ok || d.excluded(col.Name) || d.reserved(col.Name) {
			continue
		}
		d.emit(phaseOther, Statement{
			SQL:          fmt.Sprintf("ALTER SEQUENCE %s OWNED BY %s.%s", q.QName, d.dest, qi(col.Name)),
			OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}

func (d *tableDiff) diffTableSettings() {
	pre, post := d.pre, d.post
	if pre.RLS != post.RLS {
		if post.RLS {
			d.alter(phaseOther, "ENABLE ROW LEVEL SECURITY")
		} else {
			d.alter(phaseOther, "DISABLE ROW LEVEL SECURITY")
		}
	}
	if !pre.RLSForced && post.RLSForced {
		d.p.notice(post.QName, false,
			"FORCE ROW LEVEL SECURITY is not applied to the destination table: it would subject PeerDB's own writes to the policies")
	}

	preOpts, postOpts := parseReloptions(pre.Reloptions), parseReloptions(post.Reloptions)
	preValues := make(map[string]string, len(preOpts))
	for _, o := range preOpts {
		preValues[o.key] = o.value
	}
	postKeys := make(map[string]bool, len(postOpts))
	var changed []reloption
	for _, o := range postOpts {
		postKeys[o.key] = true
		if old, ok := preValues[o.key]; !ok || old != o.value {
			changed = append(changed, o)
		}
	}
	var reset []string
	for _, o := range preOpts {
		if !postKeys[o.key] && reloptionKey.MatchString(o.key) {
			reset = append(reset, o.key)
		}
	}
	if set := d.p.reloptionsSQL(post.QName, changed); set != "" {
		d.alter(phaseOther, "SET (%s)", set)
	}
	if len(reset) > 0 {
		d.alter(phaseOther, "RESET (%s)", strings.Join(reset, ", "))
	}

	preRI, postRI := replicaIdentityIndex(pre), replicaIdentityIndex(post)
	if pre.ReplicaIdentity != post.ReplicaIdentity || (post.ReplicaIdentity == "i" && preRI != postRI) {
		switch post.ReplicaIdentity {
		case "d":
			d.alter(phaseOther, "REPLICA IDENTITY DEFAULT")
		case "f":
			d.alter(phaseOther, "REPLICA IDENTITY FULL")
		case "n":
			d.alter(phaseOther, "REPLICA IDENTITY NOTHING")
		case "i":
			if postRI == "" {
				d.page("replica identity index of %s not found in the captured state", post.QName)
			} else {
				d.alter(phaseOther, "REPLICA IDENTITY USING INDEX %s", qi(postRI))
			}
		}
	}

	d.diffSequenceOwnership()
	if !eqPtr(pre.Comment, post.Comment) {
		d.emit(phaseOther, stmt("COMMENT ON TABLE %s IS %s", d.dest, qlOrNull(post.Comment)))
	}
	if pre.Owner != post.Owner && post.Owner != "" {
		st := stmt("ALTER TABLE %s OWNER TO %s", d.dest, qi(post.Owner))
		st.RequiresRoles = []string{post.Owner}
		d.emit(phaseOther, st)
	}
	d.out[phaseOther] = append(d.out[phaseOther], d.p.aclStatements(post.QName, "TABLE "+d.dest, pre, post)...)
}
