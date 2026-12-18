package ddl

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// PlanMessage turns one captured DDL message into the statements a Postgres destination must
// run to reproduce it. It is pure: it reads only the message and the targets, and the applier
// checks each statement's guards against the destination.
//
// Pre is the state PeerDB stored for each object. Every statement is idempotent: the
// destination's own catalog propagates renames to the objects that reference the renamed
// thing, so objects that keep their oid while their definition text changes are left alone
// (except for renames, validation, deferrability and trigger enabling), and planning against a
// destination already at the post state does nothing.
//
// Statements come in this order:
//
//	(a) drops of views and materialized views the source dropped, dependents first;
//	(b) "ensure" statements for what mirrored tables (and applied views) depend on: schemas,
//	    extensions, types (and missing enum labels), functions, sequences;
//	(c) per-table diffs of mirrored tables, then views and materialized views;
//	(d) changes to standalone types, and to managed functions and sequences (see prepareMessage),
//	    that exist on the destination;
//	(e) drops of other objects (types, managed functions and sequences), dependents first.
//
// Destinations older than Postgres 17 cannot run ALTER COLUMN ... SET EXPRESSION (a changed
// generation expression), and those older than 16 cannot run SET STORAGE DEFAULT: the applier
// fails on them and pages.
func PlanMessage(msg *Message, targets map[OID]Target) (Plan, error) {
	if msg == nil {
		return Plan{}, errors.New("nil DDL message")
	}
	if msg.Error != "" {
		return Plan{Notices: []Notice{{
			Object: msg.Tag,
			Message: fmt.Sprintf("DDL capture failed on the source for %s (SQLSTATE %s): %s; query: %s",
				msg.Tag, msg.SQLState, msg.Error, msg.Query),
			Page: true,
		}}}, nil
	}
	states := make([]*TableState, 0, 2*len(msg.Tables))
	for _, tc := range msg.Tables {
		states = append(states, tc.Pre)
	}
	for _, tc := range msg.Tables {
		states = append(states, tc.Post)
	}
	targets = withDescendants(targets, states)
	p := &planner{msg: msg, targets: targets, deps: newDepSet()}
	// a parent's membership statements create and attach the children planned after it
	tables := make([]*TableChange, 0, len(msg.Tables))
	for i := range msg.Tables {
		tables = append(tables, &msg.Tables[i])
	}
	slices.SortStableFunc(tables, func(a, b *TableChange) int { return targets[a.OID].Depth - targets[b.OID].Depth })
	for _, tc := range tables {
		p.planRelation(tc)
	}
	p.planDeps()
	p.ensureFunctions()
	p.ensureSequences()
	p.planStandaloneTypes()
	p.planStandaloneFunctions()
	p.planStandaloneSequences()
	p.planDroppedObjects()

	var plan Plan
	for _, part := range [][]Statement{p.droppedViews, p.ensure, p.tables, p.views, p.standalone, p.dropped} {
		plan.Statements = append(plan.Statements, part...)
	}
	plan.Notices = p.notices
	return plan, nil
}

type planner struct {
	msg          *Message
	targets      map[OID]Target
	deps         *depSet
	droppedViews []Statement
	ensure       []Statement
	tables       []Statement
	views        []Statement
	standalone   []Statement
	dropped      []Statement
	notices      []Notice
}

func (p *planner) notice(object string, page bool, format string, args ...any) {
	p.notices = append(p.notices, Notice{Object: object, Message: fmt.Sprintf(format, args...), Page: page})
}

// planRelation dispatches one relation of the message: mirrored tables and their descendants are
// diffed, views and materialized views are reproduced, everything else (tables outside the
// mirror) is ignored.
func (p *planner) planRelation(tc *TableChange) {
	if target, ok := p.targets[tc.OID]; ok {
		p.planMirroredTable(tc, target)
		return
	}
	if tc.Post != nil && (tc.Post.Relkind == "v" || tc.Post.Relkind == "m") {
		p.planView(tc)
	}
}

// withDescendants adds to targets the relations among states that descend from one, at any depth,
// as targets of their own. The destination has them under their source schema and name, as the
// schema dump or a replicated CREATE TABLE ... PARTITION OF made them, and their own DDL (an index
// or a constraint on one partition) replicates to them. Nil states are skipped.
func withDescendants(targets map[OID]Target, states []*TableState) map[OID]Target {
	out := maps.Clone(targets)
	for added := true; added; {
		added = false
		for _, state := range states {
			if state == nil {
				continue
			}
			if _, ok := out[state.OID]; ok {
				continue
			}
			for _, parent := range state.Parents {
				if t, ok := out[parent.OID]; ok {
					out[state.OID] = Target{
						Destination:     common.QualifiedTable{Namespace: state.Schema, Table: state.Name},
						ExcludedColumns: t.ExcludedColumns,
						ReservedColumns: t.ReservedColumns,
						Depth:           t.Depth + 1,
					}
					added = true
					break
				}
			}
		}
	}
	return out
}

func (p *planner) planDroppedObjects() {
	typtypes := make(map[OID]string)
	arrays := make(map[OID]struct{})
	for _, tc := range p.msg.Types {
		if tc.Pre != nil {
			typtypes[tc.OID] = tc.Pre.TypType
			if tc.Pre.ArrayOID != 0 {
				arrays[tc.Pre.ArrayOID] = struct{}{}
			}
		}
	}
	for i := len(p.msg.Dropped) - 1; i >= 0; i-- {
		d := &p.msg.Dropped[i]
		if d.ObjectType == "view" || d.ObjectType == "materialized view" {
			p.droppedViews = append(p.droppedViews, Statement{
				SQL:          "DROP " + strings.ToUpper(d.ObjectType) + " IF EXISTS " + d.Identity,
				OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: d.Identity},
			})
			continue
		}
		// internal and auto dependents (array and row types, owned sequences) go with their owner
		if !d.Original && !d.Normal {
			continue
		}
		var st Statement
		switch d.ObjectType {
		case "function", "procedure":
			if _, ok := p.msg.managedFunctions[d.ObjID]; !ok {
				continue
			}
			st = Statement{
				SQL:          "DROP " + strings.ToUpper(d.ObjectType) + " IF EXISTS " + d.Identity,
				OnlyIfExists: &ObjectRef{Kind: KindFunction, Name: d.Identity},
			}
		case "type", "domain":
			// an array type goes with its element type, and dropping it first fails
			if _, ok := arrays[d.ObjID]; ok {
				continue
			}
			kw := "TYPE"
			if d.ObjectType == "domain" || typtypes[d.ObjID] == "d" {
				kw = "DOMAIN"
			}
			st = Statement{
				SQL:          fmt.Sprintf("DROP %s IF EXISTS %s", kw, d.Identity),
				OnlyIfExists: &ObjectRef{Kind: KindType, Name: d.Identity},
			}
		case "sequence":
			if _, ok := p.msg.managedSequences[d.ObjID]; !ok {
				continue
			}
			st = Statement{
				SQL:          "DROP SEQUENCE IF EXISTS " + d.Identity,
				OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: d.Identity},
			}
		default:
			continue
		}
		p.dropped = append(p.dropped, st)
	}
}

func qi(name string) string {
	return common.QuoteIdentifier(name)
}

func ql(s string) string {
	return strings.TrimPrefix(utils.QuoteLiteral(s), " ")
}

func eqPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// stripNotValid removes the NOT VALID marker pg_get_constraintdef appends to constraints that
// are not validated, so validation alone does not look like a definition change.
func stripNotValid(def string) string {
	return strings.TrimSuffix(def, " NOT VALID")
}
