package ddl

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// depSet collects the user-defined objects that mirrored tables and applied views depend on, so
// the destination can create whatever it lacks before the table diffs use them.
type depSet struct {
	schemas    map[string]struct{}
	extensions map[string]struct{}
	types      map[OID]*TypeState
	functions  map[OID]*FunctionState
	sequences  map[OID]*SequenceState
	// object is the source object first seen depending on a function, for notices
	funcObject map[OID]string
}

func newDepSet() *depSet {
	return &depSet{
		schemas:    make(map[string]struct{}),
		extensions: make(map[string]struct{}),
		types:      make(map[OID]*TypeState),
		functions:  make(map[OID]*FunctionState),
		sequences:  make(map[OID]*SequenceState),
		funcObject: make(map[OID]string),
	}
}

func (s *depSet) add(deps *Dependencies, object string) {
	for _, e := range deps.Extensions {
		s.extensions[e] = struct{}{}
	}
	for i := range deps.Types {
		t := &deps.Types[i]
		if _, ok := s.types[t.OID]; !ok {
			s.types[t.OID] = t
			s.schemas[t.Schema] = struct{}{}
		}
	}
	for i := range deps.Functions {
		f := &deps.Functions[i]
		if _, ok := s.functions[f.OID]; !ok {
			s.functions[f.OID] = f
			s.funcObject[f.OID] = object
			s.schemas[f.Schema] = struct{}{}
		}
	}
	for i := range deps.Sequences {
		q := &deps.Sequences[i]
		if q.Identity {
			continue // created by the identity column
		}
		if _, ok := s.sequences[q.OID]; !ok {
			s.sequences[q.OID] = q
			s.schemas[q.Schema] = struct{}{}
		}
	}
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// planDeps emits the guarded "ensure" statements of step (b).
func (p *planner) planDeps() {
	for _, schema := range sortedKeys(p.deps.schemas) {
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE SCHEMA IF NOT EXISTS " + qi(schema),
			OnlyIfMissing: &ObjectRef{Kind: KindSchema, Name: schema},
		})
	}
	for _, ext := range sortedKeys(p.deps.extensions) {
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE EXTENSION IF NOT EXISTS " + qi(ext),
			OnlyIfMissing: &ObjectRef{Kind: KindExtension, Name: ext},
		})
	}
	for _, t := range orderTypes(p.deps.types) {
		p.ensureType(t)
	}
	for _, oid := range sortedKeys(p.deps.functions) {
		f := p.deps.functions[oid]
		if f.Def == nil {
			p.notice(p.deps.funcObject[oid], true,
				"%s is an aggregate or window function, which cannot be created on the destination; create it there by hand",
				f.Identity)
			continue
		}
		p.ensure = append(p.ensure, Statement{
			SQL:           strings.TrimSpace(*f.Def),
			OnlyIfMissing: &ObjectRef{Kind: KindFunction, Name: f.Identity},
		})
	}
	for _, oid := range sortedKeys(p.deps.sequences) {
		q := p.deps.sequences[oid]
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE SEQUENCE IF NOT EXISTS " + q.QName + sequenceParams(q),
			OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}

func sequenceParams(q *SequenceState) string {
	cycle := " NO CYCLE"
	if q.Cycle {
		cycle = " CYCLE"
	}
	return fmt.Sprintf(" AS %s INCREMENT BY %d MINVALUE %d MAXVALUE %d START WITH %d CACHE %d%s",
		q.Type, q.Increment, q.Min, q.Max, q.Start, q.Cache, cycle)
}

// orderTypes sorts types so that a type comes after the types it is built from (a domain's
// base type, a composite's attribute types), then by oid.
func orderTypes(types map[OID]*TypeState) []*TypeState {
	oids := sortedKeys(types)
	done := make(map[OID]bool, len(oids))
	var out []*TypeState
	var visit func(oid OID, depth int)
	visit = func(oid OID, depth int) {
		t, ok := types[oid]
		if !ok || done[oid] || depth > len(oids) {
			return
		}
		done[oid] = true
		if t.BaseTypeOID != nil {
			visit(*t.BaseTypeOID, depth+1)
		}
		for _, a := range t.Attributes {
			visit(a.TypeOID, depth+1)
		}
		out = append(out, t)
	}
	for _, oid := range oids {
		visit(oid, 0)
	}
	return out
}

func typeKeyword(t *TypeState) string {
	if t.TypType == "d" {
		return "DOMAIN"
	}
	return "TYPE"
}

func (p *planner) ensureType(t *TypeState) {
	var sql string
	switch t.TypType {
	case "e":
		labels := make([]string, 0, len(t.EnumLabels))
		for _, l := range t.EnumLabels {
			labels = append(labels, ql(l.Label))
		}
		sql = fmt.Sprintf("CREATE TYPE %s AS ENUM (%s)", t.QName, strings.Join(labels, ", "))
	case "c":
		attrs := make([]string, 0, len(t.Attributes))
		for _, a := range t.Attributes {
			attrs = append(attrs, qi(a.Name)+" "+a.Type)
		}
		sql = fmt.Sprintf("CREATE TYPE %s AS (%s)", t.QName, strings.Join(attrs, ", "))
	case "d":
		if t.BaseType == nil {
			p.notice(t.QName, true, "domain %s has no base type in the captured state", t.QName)
			return
		}
		var b strings.Builder
		fmt.Fprintf(&b, "CREATE DOMAIN %s AS %s", t.QName, *t.BaseType)
		if t.Default != nil {
			b.WriteString(" DEFAULT " + *t.Default)
		}
		if t.NotNull {
			b.WriteString(" NOT NULL")
		}
		for _, c := range t.Constraints {
			// CREATE DOMAIN cannot create NOT VALID constraints; there are no values to check
			fmt.Fprintf(&b, " CONSTRAINT %s %s", qi(c.Name), stripNotValid(c.Def))
		}
		sql = b.String()
	case "r":
		if t.RangeSubtype == nil {
			p.notice(t.QName, true, "range type %s has no subtype in the captured state", t.QName)
			return
		}
		sql = fmt.Sprintf("CREATE TYPE %s AS RANGE (subtype = %s)", t.QName, *t.RangeSubtype)
	default:
		return
	}
	p.ensure = append(p.ensure, Statement{SQL: sql, OnlyIfMissing: &ObjectRef{Kind: KindType, Name: t.QName}})
	if t.TypType == "e" {
		// an enum that already exists on the destination may lack labels added since
		for i := range t.EnumLabels {
			p.ensure = append(p.ensure, addEnumLabel(t.QName, t.EnumLabels, i))
		}
	}
	if t.Comment != nil {
		p.ensure = append(p.ensure, stmt("COMMENT ON %s %s IS %s", typeKeyword(t), t.QName, ql(*t.Comment)))
	}
}

// addEnumLabel adds labels[i] where it belongs if the destination enum lacks it. It is hoisted:
// a new enum value cannot be used in the transaction that added it.
func addEnumLabel(qname string, labels []EnumLabel, i int) Statement {
	sql := fmt.Sprintf("ALTER TYPE %s ADD VALUE IF NOT EXISTS %s", qname, ql(labels[i].Label))
	if i > 0 {
		sql += " AFTER " + ql(labels[i-1].Label)
	} else if len(labels) > 1 {
		sql += " BEFORE " + ql(labels[1].Label)
	}
	return Statement{SQL: sql, OnlyIfExists: &ObjectRef{Kind: KindType, Name: qname}, Hoist: true}
}

// planStandaloneTypes applies changes to types that exist on the destination (step d). Types
// that were just created on the source are created on the destination only once a mirrored
// table uses them; dropped types are handled with the other drops.
func (p *planner) planStandaloneTypes() {
	for i := range p.msg.Types {
		tc := &p.msg.Types[i]
		if tc.Pre == nil || tc.Post == nil {
			continue
		}
		pre, post := tc.Pre, tc.Post
		kw := typeKeyword(post)
		cur := pre.QName
		guarded := func(format string, args ...any) {
			st := stmt(format, args...)
			st.OnlyIfExists = &ObjectRef{Kind: KindType, Name: cur}
			p.standalone = append(p.standalone, st)
		}
		if pre.Name != post.Name {
			guarded("ALTER %s %s RENAME TO %s", kw, cur, qi(post.Name))
			cur = qi(pre.Schema) + "." + qi(post.Name)
		}
		if pre.Schema != post.Schema {
			guarded("ALTER %s %s SET SCHEMA %s", kw, cur, qi(post.Schema))
		}
		cur = post.QName

		switch post.TypType {
		case "e":
			preLabels := make(map[OID]string, len(pre.EnumLabels))
			for _, l := range pre.EnumLabels {
				preLabels[l.OID] = l.Label
			}
			for j, l := range post.EnumLabels {
				if old, ok := preLabels[l.OID]; !ok {
					p.standalone = append(p.standalone, addEnumLabel(cur, post.EnumLabels, j))
				} else if old != l.Label {
					guarded("ALTER TYPE %s RENAME VALUE %s TO %s", cur, ql(old), ql(l.Label))
				}
			}
		case "c":
			p.diffCompositeAttributes(pre, post, guarded)
		case "d":
			p.diffDomain(pre, post, guarded)
		}
		if !eqPtr(pre.Comment, post.Comment) {
			guarded("COMMENT ON %s %s IS %s", kw, cur, qlOrNull(post.Comment))
		}
	}
}

func (p *planner) diffCompositeAttributes(pre, post *TypeState, guarded func(string, ...any)) {
	preBy := make(map[int16]*TypeAttribute, len(pre.Attributes))
	for i := range pre.Attributes {
		preBy[pre.Attributes[i].Attnum] = &pre.Attributes[i]
	}
	postBy := make(map[int16]*TypeAttribute, len(post.Attributes))
	for i := range post.Attributes {
		postBy[post.Attributes[i].Attnum] = &post.Attributes[i]
	}
	for _, attnum := range sortedKeys(preBy) {
		a := preBy[attnum]
		b, ok := postBy[attnum]
		if !ok {
			guarded("ALTER TYPE %s DROP ATTRIBUTE IF EXISTS %s", post.QName, qi(a.Name))
			continue
		}
		if a.Name != b.Name {
			guarded("ALTER TYPE %s RENAME ATTRIBUTE %s TO %s", post.QName, qi(a.Name), qi(b.Name))
		}
		if a.Type != b.Type {
			guarded("ALTER TYPE %s ALTER ATTRIBUTE %s TYPE %s", post.QName, qi(b.Name), b.Type)
		}
	}
	for _, attnum := range sortedKeys(postBy) {
		if _, ok := preBy[attnum]; !ok {
			b := postBy[attnum]
			guarded("ALTER TYPE %s ADD ATTRIBUTE %s %s", post.QName, qi(b.Name), b.Type)
		}
	}
}

func (p *planner) diffDomain(pre, post *TypeState, guarded func(string, ...any)) {
	preBy := make(map[string]*DomainConstraint, len(pre.Constraints))
	for i := range pre.Constraints {
		preBy[pre.Constraints[i].Name] = &pre.Constraints[i]
	}
	postBy := make(map[string]*DomainConstraint, len(post.Constraints))
	for i := range post.Constraints {
		postBy[post.Constraints[i].Name] = &post.Constraints[i]
	}
	for _, name := range sortedKeys(preBy) {
		a := preBy[name]
		if b, ok := postBy[name]; !ok || stripNotValid(a.Def) != stripNotValid(b.Def) {
			guarded("ALTER DOMAIN %s DROP CONSTRAINT IF EXISTS %s", post.QName, qi(name))
		}
	}
	if !eqPtr(pre.Default, post.Default) {
		if post.Default == nil {
			guarded("ALTER DOMAIN %s DROP DEFAULT", post.QName)
		} else {
			guarded("ALTER DOMAIN %s SET DEFAULT %s", post.QName, *post.Default)
		}
	}
	if pre.NotNull != post.NotNull {
		if post.NotNull {
			guarded("ALTER DOMAIN %s SET NOT NULL", post.QName)
		} else {
			guarded("ALTER DOMAIN %s DROP NOT NULL", post.QName)
		}
	}
	for _, name := range sortedKeys(postBy) {
		b := postBy[name]
		a, ok := preBy[name]
		switch {
		case !ok || stripNotValid(a.Def) != stripNotValid(b.Def):
			guarded("ALTER DOMAIN %s ADD CONSTRAINT %s %s", post.QName, qi(name), b.Def)
		case !a.Validated && b.Validated:
			guarded("ALTER DOMAIN %s VALIDATE CONSTRAINT %s", post.QName, qi(name))
		}
	}
}

func (p *planner) planStandaloneFunctions() {
	seen := make(map[OID]bool)
	for i := range p.msg.Functions {
		f := &p.msg.Functions[i]
		if seen[f.OID] || f.Def == nil {
			continue
		}
		seen[f.OID] = true
		p.standalone = append(p.standalone, Statement{
			SQL:          strings.TrimSpace(*f.Def),
			OnlyIfExists: &ObjectRef{Kind: KindFunction, Name: f.Identity},
		})
	}
}

func (p *planner) planStandaloneSequences() {
	seen := make(map[OID]bool)
	for i := range p.msg.Sequences {
		q := &p.msg.Sequences[i]
		if seen[q.OID] || q.Identity {
			continue
		}
		seen[q.OID] = true
		p.standalone = append(p.standalone, Statement{
			SQL:          "ALTER SEQUENCE " + q.QName + sequenceParams(q),
			OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}
