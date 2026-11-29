package ddl

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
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

// planDeps emits the guarded "ensure" statements of step (b).
func (p *planner) planDeps() {
	for _, schema := range slices.Sorted(maps.Keys(p.deps.schemas)) {
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE SCHEMA IF NOT EXISTS " + qi(schema),
			OnlyIfMissing: &ObjectRef{Kind: KindSchema, Name: schema},
		})
	}
	for _, ext := range slices.Sorted(maps.Keys(p.deps.extensions)) {
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE EXTENSION IF NOT EXISTS " + qi(ext),
			OnlyIfMissing: &ObjectRef{Kind: KindExtension, Name: ext},
		})
	}
	changed := make(map[OID]*TypeState)
	for _, tc := range p.msg.Types {
		if tc.Pre != nil && tc.Post != nil {
			changed[tc.OID] = tc.Pre
		}
	}
	for _, t := range orderTypes(p.deps.types) {
		// a type this message changes is ensured as it was before, and planStandaloneTypes changes it
		if pre, ok := changed[t.OID]; ok {
			t = pre
		}
		p.ensureType(t)
	}
}

// orderTypes sorts types so that a type comes after the types it is built from (a domain's
// base type, a composite's attribute types), then by oid.
func orderTypes(types map[OID]*TypeState) []*TypeState {
	done := make(map[OID]bool, len(types))
	var out []*TypeState
	var visit func(oid OID)
	visit = func(oid OID) {
		t, ok := types[oid]
		if !ok || done[oid] {
			return
		}
		done[oid] = true
		if t.BaseTypeOID != nil {
			visit(*t.BaseTypeOID)
		}
		for _, a := range t.Attributes {
			visit(a.TypeOID)
		}
		out = append(out, t)
	}
	for _, oid := range slices.Sorted(maps.Keys(types)) {
		visit(oid)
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
		p.ensure = append(p.ensure, addEnumLabels(t.QName, t.EnumLabels, nil)...)
	}
	if t.Comment != nil {
		p.ensure = append(p.ensure, stmt("COMMENT ON %s %s IS %s", typeKeyword(t), t.QName, ql(*t.Comment)))
	}
}

// addEnumLabels adds the labels not in existing (label oid to its name) where they belong, if the
// destination enum lacks them. They are hoisted, because a new enum value cannot be used in the
// transaction that added it, so they run while the destination still has the message's pre
// state: qname and existing name the type and its labels as they are then. Each label goes
// BEFORE the one after it, last label first, so that every neighbor named already exists; the
// last label goes AFTER the one before it if that exists already, and at the end otherwise.
func addEnumLabels(qname string, labels []EnumLabel, existing map[OID]string) []Statement {
	var out []Statement
	for i := len(labels) - 1; i >= 0; i-- {
		if _, ok := existing[labels[i].OID]; ok {
			continue
		}
		sql := fmt.Sprintf("ALTER TYPE %s ADD VALUE IF NOT EXISTS %s", qname, ql(labels[i].Label))
		if i+1 < len(labels) {
			next, ok := existing[labels[i+1].OID]
			if !ok {
				next = labels[i+1].Label
			}
			sql += " BEFORE " + ql(next)
		} else if i > 0 {
			if prev, ok := existing[labels[i-1].OID]; ok {
				sql += " AFTER " + ql(prev)
			}
		}
		out = append(out, Statement{SQL: sql, OnlyIfExists: &ObjectRef{Kind: KindType, Name: qname}, Hoist: true})
	}
	return out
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
		// a rename or SET SCHEMA runs only while the type has its old name
		if pre.Name != post.Name {
			p.typeStatement(&ObjectRef{Kind: KindType, Name: cur}, nil,
				"ALTER "+kw+" "+cur+" RENAME TO "+qi(post.Name))
			cur = common.QualifiedTable{Namespace: pre.Schema, Table: post.Name}.String()
		}
		if pre.Schema != post.Schema {
			p.typeStatement(&ObjectRef{Kind: KindType, Name: cur}, nil,
				"ALTER "+kw+" "+cur+" SET SCHEMA "+qi(post.Schema))
		}
		cur = post.QName
		exists := &ObjectRef{Kind: KindType, Name: cur}

		switch post.TypType {
		case "e":
			preLabels := make(map[OID]string, len(pre.EnumLabels))
			for _, l := range pre.EnumLabels {
				preLabels[l.OID] = l.Label
			}
			p.standalone = append(p.standalone, addEnumLabels(pre.QName, post.EnumLabels, preLabels)...)
			for _, l := range post.EnumLabels {
				if old, ok := preLabels[l.OID]; ok && old != l.Label {
					p.typeStatement(subRef(KindEnumLabel, cur, old), subRef(KindEnumLabel, cur, l.Label),
						"ALTER TYPE "+cur+" RENAME VALUE "+ql(old)+" TO "+ql(l.Label))
				}
			}
		case "c":
			p.diffCompositeAttributes(pre, post)
		case "d":
			p.diffDomain(pre, post)
		}
		if !eqPtr(pre.Comment, post.Comment) {
			p.typeStatement(exists, nil, "COMMENT ON "+kw+" "+cur+" IS "+qlOrNull(post.Comment))
		}
	}
}

// typeStatement emits a guarded statement on a standalone type.
func (p *planner) typeStatement(exists, missing *ObjectRef, sql string) {
	p.standalone = append(p.standalone, Statement{SQL: sql, OnlyIfExists: exists, OnlyIfMissing: missing})
}

// diffCompositeAttributes changes the attributes of a composite type. Attribute guards are
// KindColumn on the type's relation, named by the type's quoted qualified name. CASCADE changes
// the type's typed tables too, as on the source, where it is the only way to change such a type.
func (p *planner) diffCompositeAttributes(pre, post *TypeState) {
	typ := post.QName
	exists := &ObjectRef{Kind: KindType, Name: typ}
	attr := func(name string) *ObjectRef { return subRef(KindColumn, typ, name) }
	preBy := make(map[int16]*TypeAttribute, len(pre.Attributes))
	for i := range pre.Attributes {
		preBy[pre.Attributes[i].Attnum] = &pre.Attributes[i]
	}
	postBy := make(map[int16]*TypeAttribute, len(post.Attributes))
	for i := range post.Attributes {
		postBy[post.Attributes[i].Attnum] = &post.Attributes[i]
	}
	for _, attnum := range slices.Sorted(maps.Keys(preBy)) {
		a := preBy[attnum]
		b, ok := postBy[attnum]
		if !ok {
			p.typeStatement(exists, nil, "ALTER TYPE "+typ+" DROP ATTRIBUTE IF EXISTS "+qi(a.Name)+" CASCADE")
			continue
		}
		if a.Name != b.Name {
			p.typeStatement(attr(a.Name), attr(b.Name),
				"ALTER TYPE "+typ+" RENAME ATTRIBUTE "+qi(a.Name)+" TO "+qi(b.Name)+" CASCADE")
		}
		if a.Type != b.Type {
			p.typeStatement(attr(b.Name), nil, "ALTER TYPE "+typ+" ALTER ATTRIBUTE "+qi(b.Name)+" TYPE "+b.Type+" CASCADE")
		}
	}
	for _, attnum := range slices.Sorted(maps.Keys(postBy)) {
		if _, ok := preBy[attnum]; !ok {
			b := postBy[attnum]
			p.typeStatement(exists, attr(b.Name), "ALTER TYPE "+typ+" ADD ATTRIBUTE "+qi(b.Name)+" "+b.Type+" CASCADE")
		}
	}
}

func (p *planner) diffDomain(pre, post *TypeState) {
	typ := post.QName
	exists := &ObjectRef{Kind: KindType, Name: typ}
	guarded := func(sql string) { p.typeStatement(exists, nil, sql) }
	con := func(name string) *ObjectRef { return subRef(KindDomainConstraint, typ, name) }
	preBy := make(map[string]*DomainConstraint, len(pre.Constraints))
	for i := range pre.Constraints {
		preBy[pre.Constraints[i].Name] = &pre.Constraints[i]
	}
	postBy := make(map[string]*DomainConstraint, len(post.Constraints))
	for i := range post.Constraints {
		postBy[post.Constraints[i].Name] = &post.Constraints[i]
	}
	for _, name := range slices.Sorted(maps.Keys(preBy)) {
		a := preBy[name]
		if b, ok := postBy[name]; !ok || stripNotValid(a.Def) != stripNotValid(b.Def) {
			guarded("ALTER DOMAIN " + typ + " DROP CONSTRAINT IF EXISTS " + qi(name))
		}
	}
	if !eqPtr(pre.Default, post.Default) {
		if post.Default == nil {
			guarded("ALTER DOMAIN " + typ + " DROP DEFAULT")
		} else {
			guarded("ALTER DOMAIN " + typ + " SET DEFAULT " + *post.Default)
		}
	}
	if pre.NotNull != post.NotNull {
		if post.NotNull {
			guarded("ALTER DOMAIN " + typ + " SET NOT NULL")
		} else {
			guarded("ALTER DOMAIN " + typ + " DROP NOT NULL")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(postBy)) {
		b := postBy[name]
		a, ok := preBy[name]
		switch {
		case !ok || stripNotValid(a.Def) != stripNotValid(b.Def):
			p.typeStatement(exists, con(name), "ALTER DOMAIN "+typ+" ADD CONSTRAINT "+qi(name)+" "+b.Def)
		case !a.Validated && b.Validated:
			p.typeStatement(con(name), nil, "ALTER DOMAIN "+typ+" VALIDATE CONSTRAINT "+qi(name))
		}
	}
}

func qlOrNull(s *string) string {
	if s == nil {
		return "NULL"
	}
	return ql(*s)
}

func stmt(format string, args ...any) Statement {
	return Statement{SQL: fmt.Sprintf(format, args...)}
}
