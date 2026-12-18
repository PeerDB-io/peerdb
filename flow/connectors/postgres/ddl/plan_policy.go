package ddl

import (
	"fmt"
	"slices"
	"strings"
)

func (d *tableDiff) polRef(name string) *ObjectRef { return subRef(KindPolicy, d.dest, name) }

var policyCommands = map[string]string{"r": "SELECT", "a": "INSERT", "w": "UPDATE", "d": "DELETE", "*": "ALL"}

func policyChanged(a, b *Policy) bool {
	return a.Permissive != b.Permissive || a.Cmd != b.Cmd || !slices.Equal(a.Roles, b.Roles) ||
		!eqPtr(a.Using, b.Using) || !eqPtr(a.WithCheck, b.WithCheck)
}

func (d *tableDiff) diffPolicies() {
	all := func(*Policy) bool { return true }
	ps := pairs(filterPtrs(d.pre.Policies, all), filterPtrs(d.post.Policies, all),
		func(x *Policy) OID { return x.OID }, func(x *Policy) string { return x.Name })
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.dropPolicy(a.Name, nil)
		case a == nil:
			d.createPolicy(b)
		case policyChanged(a, b):
			// ALTER POLICY keeps the oid, so a changed body is recreated whatever the oid; the
			// post expression text is valid on the destination, whose renames match the source's.
			// A restrictive policy stays until its replacement can be created, since without it
			// the roles it restricts would see more than on the source. A permissive one goes
			// either way, which only takes access away.
			var keepFor []string
			if !a.Permissive {
				_, keepFor = policyRoles(b)
			}
			d.dropPolicy(a.Name, keepFor)
			d.createPolicy(b)
		case a.Name != b.Name:
			d.guarded(phaseOther, d.polRef(a.Name), d.polRef(b.Name),
				"ALTER POLICY "+qi(a.Name)+" ON "+d.dest+" RENAME TO "+qi(b.Name))
		}
	}
	d.diffRowSecurity()
}

func (d *tableDiff) diffRowSecurity() {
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
}

// dropPolicy drops a policy, unless one of requiredRoles is missing on the destination.
func (d *tableDiff) dropPolicy(name string, requiredRoles []string) {
	d.emit(phaseDrop, Statement{SQL: "DROP POLICY IF EXISTS " + qi(name) + " ON " + d.dest, RequiresRoles: requiredRoles})
}

// policyRoles returns the TO list of a policy, and the roles it needs on the destination.
func policyRoles(x *Policy) ([]string, []string) {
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
	return roles, required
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
	roles, required := policyRoles(x)
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE POLICY %s ON %s AS %s FOR %s TO %s", qi(x.Name), d.dest, kind, cmd, strings.Join(roles, ", "))
	if x.Using != nil {
		fmt.Fprintf(&b, " USING (%s)", *x.Using)
	}
	if x.WithCheck != nil {
		fmt.Fprintf(&b, " WITH CHECK (%s)", *x.WithCheck)
	}
	d.emit(phaseOther, Statement{SQL: b.String(), OnlyIfMissing: d.polRef(x.Name), RequiresRoles: required})
}
