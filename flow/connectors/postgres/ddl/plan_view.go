package ddl

import (
	"fmt"
	"slices"
	"strings"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// planView reproduces a view or materialized view, when every relation it reads exists on the
// destination under the same name: mirrored tables replicated to a table of the same name, or
// relations the mirror does not replicate (guarded, so the statement is skipped when they are
// missing).
func (p *planner) planView(tc *TableChange) {
	post := tc.Post
	var guards []ObjectRef
	for _, rel := range post.DependsOn.Relations {
		target, ok := p.targets[rel.OID]
		if !ok {
			guards = append(guards, ObjectRef{Kind: KindRelation, Name: rel.QName})
			continue
		}
		if rel.Schema != target.Destination.Namespace || rel.Name != target.Destination.Table {
			p.notice(post.QName, false,
				"%s reads %s, which is replicated to %s under another name; the view is not replicated",
				post.QName, rel.QName, target.Destination.String())
			return
		}
	}
	p.deps.add(&post.DependsOn, post.QName)

	kw := "VIEW"
	if post.Relkind == "m" {
		kw = "MATERIALIZED VIEW"
	}
	emit := func(st Statement) {
		st.OnlyIfAllExist = guards
		p.views = append(p.views, st)
	}
	exists := func(name string) *ObjectRef { return &ObjectRef{Kind: KindRelation, Name: name} }

	if p.msg.Tag == "REFRESH MATERIALIZED VIEW" {
		if post.Relkind == "m" {
			emit(Statement{SQL: "REFRESH MATERIALIZED VIEW " + post.QName, OnlyIfExists: exists(post.QName)})
		}
		return
	}

	pre := tc.Pre
	if pre != nil && pre.QName != post.QName {
		cur := pre.QName
		if pre.Name != post.Name {
			emit(Statement{SQL: fmt.Sprintf("ALTER %s %s RENAME TO %s", kw, cur, qi(post.Name)), OnlyIfExists: exists(cur)})
			cur = common.QualifiedTable{Namespace: pre.Schema, Table: post.Name}.String()
		}
		if pre.Schema != post.Schema {
			emit(Statement{SQL: fmt.Sprintf("ALTER %s %s SET SCHEMA %s", kw, cur, qi(post.Schema)), OnlyIfExists: exists(cur)})
		}
	}

	if post.ViewDef == nil {
		return
	}
	def := strings.TrimRight(strings.TrimSpace(*post.ViewDef), ";")
	with := ""
	if opts := p.reloptionsSQL(post.QName, parseReloptions(post.Reloptions)); opts != "" {
		with = " WITH (" + opts + ")"
	}
	defChanged := pre == nil || !eqPtr(pre.ViewDef, post.ViewDef) || !slices.Equal(pre.Reloptions, post.Reloptions)
	if defChanged {
		switch {
		case post.Relkind == "m" && pre == nil:
			emit(stmt("CREATE MATERIALIZED VIEW IF NOT EXISTS %s%s AS %s WITH DATA", post.QName, with, def))
		case post.Relkind == "m":
			emit(stmt("DROP MATERIALIZED VIEW IF EXISTS %s", post.QName))
			emit(stmt("CREATE MATERIALIZED VIEW %s%s AS %s WITH DATA", post.QName, with, def))
		case pre != nil && viewColumnsIncompatible(pre, post):
			emit(stmt("DROP VIEW IF EXISTS %s", post.QName))
			emit(stmt("CREATE VIEW %s%s AS %s", post.QName, with, def))
		default:
			emit(stmt("CREATE OR REPLACE VIEW %s%s AS %s", post.QName, with, def))
		}
	}
	if (pre == nil && post.Comment != nil) || (pre != nil && !eqPtr(pre.Comment, post.Comment)) {
		emit(Statement{
			SQL:          fmt.Sprintf("COMMENT ON %s %s IS %s", kw, post.QName, qlOrNull(post.Comment)),
			OnlyIfExists: exists(post.QName),
		})
	}
}

// viewColumnsIncompatible reports whether CREATE OR REPLACE VIEW cannot turn pre into post: it
// can only add columns at the end.
func viewColumnsIncompatible(pre, post *TableState) bool {
	postBy := columnsByAttnum(post.Columns)
	for i := range pre.Columns {
		a := &pre.Columns[i]
		b, ok := postBy[a.Attnum]
		if !ok || a.Name != b.Name || a.Type != b.Type {
			return true
		}
	}
	return false
}
