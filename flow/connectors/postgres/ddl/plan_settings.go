package ddl

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

func (d *tableDiff) commentColumn(name string, comment *string) {
	d.guarded(phaseOther, d.colRef(name), nil,
		fmt.Sprintf("COMMENT ON COLUMN %s.%s IS %s", d.dest, qi(name), qlOrNull(comment)))
}

func (d *tableDiff) commentConstraint(name string, comment *string) {
	d.guarded(phaseOther, d.conRef(name), nil,
		fmt.Sprintf("COMMENT ON CONSTRAINT %s ON %s IS %s", qi(name), d.dest, qlOrNull(comment)))
}

func (d *tableDiff) commentIndex(name string, comment *string) {
	d.guarded(phaseOther, d.idxRef(name), nil, "COMMENT ON INDEX "+d.qindex(name)+" IS "+qlOrNull(comment))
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

// diffComments reproduces comments on the table's columns, constraints and indexes, by their post
// names (renames run first). A constraint or index that is recreated has lost its comment.
func (d *tableDiff) diffComments() {
	for _, ab := range d.altered {
		if !eqPtr(ab[0].Comment, ab[1].Comment) {
			d.commentColumn(ab[1].Name, ab[1].Comment)
		}
	}
	for _, c := range d.added {
		if c.Comment != nil {
			d.commentColumn(c.Name, c.Comment)
		}
	}
	var created []*Constraint
	for _, ab := range constraintPairs(d.pre, d.post) {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
		case a == nil || constraintRecreated(a, b):
			created = append(created, b)
		case !eqPtr(a.Comment, b.Comment):
			d.commentConstraint(b.Name, b.Comment)
		}
	}
	slices.SortStableFunc(created, byConstraintRank)
	for _, c := range created {
		if c.Comment != nil {
			d.commentConstraint(c.Name, c.Comment)
		}
	}
	for _, ab := range indexPairs(d.pre, d.post) {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
		case a == nil || indexRecreated(a, b):
			if b.Comment != nil && b.Using != nil {
				d.commentIndex(b.Name, b.Comment)
			}
		case !eqPtr(a.Comment, b.Comment):
			d.commentIndex(b.Name, b.Comment)
		}
	}
}

// diffTableSettings reproduces the table's storage parameters, replica identity and comment.
func (d *tableDiff) diffTableSettings() {
	pre, post := d.pre, d.post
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
		d.alter(phaseOther, "SET ("+set+")")
	}
	if len(reset) > 0 {
		d.alter(phaseOther, "RESET ("+strings.Join(reset, ", ")+")")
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
				d.alter(phaseOther, "REPLICA IDENTITY USING INDEX "+qi(postRI))
			}
		}
	}

	if !eqPtr(pre.Comment, post.Comment) {
		d.emit(phaseOther, stmt("COMMENT ON TABLE %s IS %s", d.dest, qlOrNull(post.Comment)))
	}
}
