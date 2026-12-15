package ddl

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// tablePrivileges are the aclitem letters of table privileges, in the order they are rendered.
const tablePrivileges = "rawdDxtm"

var privilegeNames = map[byte]string{
	'r': "SELECT", 'a': "INSERT", 'w': "UPDATE", 'd': "DELETE",
	'D': "TRUNCATE", 'x': "REFERENCES", 't': "TRIGGER", 'm': "MAINTAIN",
}

// grants maps a grantee ("" for PUBLIC) to its privileges, and each privilege to whether it
// carries the grant option.
type grants map[string]map[byte]bool

// parseACL parses aclitem texts, "grantee=privs/grantor", where an empty grantee is PUBLIC, a
// '*' after a letter is the grant option, and names are double-quoted when needed. Entries of
// one grantee from several grantors are merged. It also returns, by grantor, the privileges each
// role granted to other roles.
func parseACL(items []string) (grants, map[string]map[byte]struct{}, error) {
	g := make(grants)
	granted := make(map[string]map[byte]struct{})
	for _, item := range items {
		grantee, rest, err := parseACLName(item)
		if err != nil {
			return nil, nil, err
		}
		if !strings.HasPrefix(rest, "=") {
			return nil, nil, fmt.Errorf("invalid aclitem %q", item)
		}
		privs, grantor, ok := strings.Cut(rest[1:], "/")
		if !ok {
			return nil, nil, fmt.Errorf("invalid aclitem %q", item)
		}
		if strings.HasPrefix(grantor, `"`) {
			var tail string
			if grantor, tail, err = parseACLName(grantor); err != nil || tail != "" {
				return nil, nil, fmt.Errorf("invalid aclitem %q", item)
			}
		}
		set := g[grantee]
		if set == nil {
			set = make(map[byte]bool)
			g[grantee] = set
		}
		for i := 0; i < len(privs); i++ {
			c := privs[i]
			if _, ok := privilegeNames[c]; !ok {
				return nil, nil, fmt.Errorf("unknown privilege %q in aclitem %q", c, item)
			}
			option := i+1 < len(privs) && privs[i+1] == '*'
			if option {
				i++
			}
			set[c] = set[c] || option
			if grantor != grantee {
				if granted[grantor] == nil {
					granted[grantor] = make(map[byte]struct{})
				}
				granted[grantor][c] = struct{}{}
			}
		}
	}
	return g, granted, nil
}

// parseACLName reads the grantee at the start of an aclitem and returns the rest.
func parseACLName(s string) (string, string, error) {
	if !strings.HasPrefix(s, `"`) {
		i := strings.IndexByte(s, '=')
		if i < 0 {
			return "", "", fmt.Errorf("invalid aclitem %q", s)
		}
		return s[:i], s[i:], nil
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] == '"' {
			if i+1 < len(s) && s[i+1] == '"' {
				b.WriteByte('"')
				i++
				continue
			}
			return b.String(), s[i+1:], nil
		}
		b.WriteByte(s[i])
	}
	return "", "", fmt.Errorf("invalid aclitem %q", s)
}

func privilegeList(letters []byte) string {
	names := make([]string, 0, len(letters))
	for _, c := range letters {
		names = append(names, privilegeNames[c])
	}
	return strings.Join(names, ", ")
}

// diffACL diffs the table's privileges per grantee. The owners' own entries are skipped: they
// are implicit, and revoking them could lock PeerDB out. A nil ACL is the default, which grants
// nothing to anyone but the owner.
func (d *tableDiff) diffACL() {
	pre, post := d.pre, d.post
	before, grantedBefore, err := parseACL(pre.ACL)
	if err != nil {
		d.page("cannot parse the previous privileges of %s: %v", post.QName, err)
		return
	}
	after, _, err := parseACL(post.ACL)
	if err != nil {
		d.page("cannot parse the privileges of %s: %v", post.QName, err)
		return
	}
	grantees := make(map[string]struct{})
	for g := range before {
		grantees[g] = struct{}{}
	}
	for g := range after {
		grantees[g] = struct{}{}
	}
	for _, g := range slices.Sorted(maps.Keys(grantees)) {
		if g == pre.Owner || g == post.Owner {
			continue
		}
		role, required := "PUBLIC", []string(nil)
		if g != "" {
			role, required = qi(g), []string{g}
		}
		var grant, grantOption, revoke, revokeOption []byte
		for i := range len(tablePrivileges) {
			c := tablePrivileges[i]
			was, had := before[g][c]
			is, has := after[g][c]
			switch {
			case has && !had:
				if is {
					grantOption = append(grantOption, c)
				} else {
					grant = append(grant, c)
				}
			case had && !has:
				revoke = append(revoke, c)
			case has && is && !was:
				grantOption = append(grantOption, c)
			case has && was && !is:
				revokeOption = append(revokeOption, c)
			}
		}
		add := func(format string, privs []byte) {
			if len(privs) > 0 {
				d.emit(phaseOther, Statement{
					SQL: fmt.Sprintf(format, privilegeList(privs), "TABLE "+d.dest, role), RequiresRoles: required,
				})
			}
		}
		// The source revoked privileges that the grantee had granted on only with CASCADE, which
		// removed those grants too; without it, the destination fails with dependent privileges.
		revokeFormat := func(format string, privs []byte) string {
			if slices.ContainsFunc(privs, func(c byte) bool {
				_, ok := grantedBefore[g][c]
				return ok
			}) {
				return format + " CASCADE"
			}
			return format
		}
		add("GRANT %s ON %s TO %s", grant)
		add("GRANT %s ON %s TO %s WITH GRANT OPTION", grantOption)
		add(revokeFormat("REVOKE GRANT OPTION FOR %s ON %s FROM %s", revokeOption), revokeOption)
		add(revokeFormat("REVOKE %s ON %s FROM %s", revoke), revoke)
	}
}

// diffOwnership reproduces the table's owner and privileges.
func (d *tableDiff) diffOwnership() {
	pre, post := d.pre, d.post
	if pre.Owner != post.Owner && post.Owner != "" {
		st := stmt("ALTER TABLE %s OWNER TO %s", d.dest, qi(post.Owner))
		st.RequiresRoles = []string{post.Owner}
		d.emit(phaseOther, st)
	}
	d.diffACL()
}
