package ddl

import (
	"errors"
	"fmt"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/connectors/utils"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// PlanMessage turns one captured DDL message into the statements a Postgres destination must
// run to reproduce it. It is pure: it reads only the message and the resolver, and the applier
// checks each statement's guards against the destination.
//
// Statements come in this order:
//
//	(a) drops of views and materialized views the source dropped, dependents first;
//	(b) "ensure" statements for what mirrored tables (and applied views) depend on: schemas,
//	    extensions, types (and missing enum labels), functions, sequences;
//	(c) per-table diffs of mirrored tables, then views and materialized views;
//	(d) changes to standalone types, functions and sequences that exist on the destination;
//	(e) drops of other objects (functions, types, sequences), dependents first.
//
// Destinations older than Postgres 17 cannot run ALTER COLUMN ... SET EXPRESSION (a changed
// generation expression), and those older than 16 cannot run SET STORAGE DEFAULT: the applier
// fails on them and pages.
func PlanMessage(msg *Message, r Resolver) (Plan, error) {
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
	p := &planner{msg: msg, r: r, deps: newDepSet()}
	p.planDroppedViews()
	for i := range msg.Tables {
		p.planRelation(&msg.Tables[i])
	}
	p.planDeps()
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
	r            Resolver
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

// planRelation dispatches one relation of the message: mirrored tables are diffed, views and
// materialized views are reproduced, everything else (partitions, tables outside the mirror)
// is ignored.
func (p *planner) planRelation(tc *TableChange) {
	if target, ok := p.r.Target(tc.OID); ok {
		p.planMirroredTable(tc, target)
		return
	}
	if tc.Post != nil && (tc.Post.Relkind == "v" || tc.Post.Relkind == "m") {
		p.planView(tc)
	}
}

func (p *planner) planDroppedViews() {
	for i := len(p.msg.Dropped) - 1; i >= 0; i-- {
		d := &p.msg.Dropped[i]
		var kw string
		switch d.ObjectType {
		case "view":
			kw = "VIEW"
		case "materialized view":
			kw = "MATERIALIZED VIEW"
		default:
			continue
		}
		p.droppedViews = append(p.droppedViews, Statement{
			SQL:          fmt.Sprintf("DROP %s IF EXISTS %s", kw, d.Identity),
			OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: d.Identity},
		})
	}
}

func (p *planner) planDroppedObjects() {
	typtypes := make(map[OID]string)
	for _, tc := range p.msg.Types {
		if tc.Pre != nil {
			typtypes[tc.OID] = tc.Pre.TypType
		}
	}
	for i := len(p.msg.Dropped) - 1; i >= 0; i-- {
		d := &p.msg.Dropped[i]
		// internal and auto dependents (array and row types, owned sequences) go with their owner
		if !d.Original && !d.Normal {
			continue
		}
		var st Statement
		switch d.ObjectType {
		case "function", "procedure":
			st = Statement{
				SQL:          fmt.Sprintf("DROP %s IF EXISTS %s", strings.ToUpper(d.ObjectType), d.Identity),
				OnlyIfExists: &ObjectRef{Kind: KindFunction, Name: d.Identity},
			}
		case "type", "domain":
			if strings.HasSuffix(d.Identity, "[]") {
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

func qlOrNull(s *string) string {
	if s == nil {
		return "NULL"
	}
	return ql(*s)
}

func stmt(format string, args ...any) Statement {
	return Statement{SQL: fmt.Sprintf(format, args...)}
}

func eqPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// splitQName splits a possibly quoted, possibly schema-qualified SQL name into its unquoted
// parts.
func splitQName(q string) []string {
	var parts []string
	var cur strings.Builder
	inQuote := false
	for i := 0; i < len(q); i++ {
		c := q[i]
		switch {
		case inQuote && c == '"' && i+1 < len(q) && q[i+1] == '"':
			cur.WriteByte('"')
			i++
		case c == '"':
			inQuote = !inQuote
		case !inQuote && c == '.':
			parts = append(parts, cur.String())
			cur.Reset()
		case !inQuote && (c == ' ' || c == '\t' || c == '\n'):
		case !inQuote && c >= 'A' && c <= 'Z':
			cur.WriteByte(c + ('a' - 'A'))
		default:
			cur.WriteByte(c)
		}
	}
	return append(parts, cur.String())
}

// normQName renders a qualified name in one canonical quoting, so two spellings of the same
// name compare equal.
func normQName(q string) string {
	parts := splitQName(q)
	for i, part := range parts {
		parts[i] = qi(part)
	}
	return strings.Join(parts, ".")
}

// schemaPrefix is the quoted schema of a qualified name followed by a dot, or "" when the
// name is not qualified.
func schemaPrefix(q string) string {
	parts := splitQName(q)
	if len(parts) < 2 {
		return ""
	}
	return qi(parts[len(parts)-2]) + "."
}

// stripNotValid removes the NOT VALID marker pg_get_constraintdef appends to constraints that
// are not validated, so validation alone does not look like a definition change.
func stripNotValid(def string) string {
	return strings.TrimSuffix(def, " NOT VALID")
}
