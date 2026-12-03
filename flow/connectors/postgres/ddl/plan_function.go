package ddl

import (
	"fmt"
	"strings"
)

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

// ensureFunctions creates the functions mirrored tables and views depend on, when the
// destination lacks them.
func (p *planner) ensureFunctions() {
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
}

func dropFunction(d *DroppedObject) Statement {
	return Statement{
		SQL:          fmt.Sprintf("DROP %s IF EXISTS %s", strings.ToUpper(d.ObjectType), d.Identity),
		OnlyIfExists: &ObjectRef{Kind: KindFunction, Name: d.Identity},
	}
}
