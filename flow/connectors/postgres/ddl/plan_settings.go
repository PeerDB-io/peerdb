package ddl

import (
	"regexp"
	"strings"
)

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
