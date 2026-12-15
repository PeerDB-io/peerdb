package ddl

import (
	"maps"
	"slices"
	"strings"
)

func (p *planner) planStandaloneFunctions() {
	seen := make(map[OID]bool)
	for i := range p.msg.Functions {
		f := &p.msg.Functions[i]
		if _, managed := p.msg.managedFunctions[f.OID]; seen[f.OID] || f.Def == nil || !managed {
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
	for _, oid := range slices.Sorted(maps.Keys(p.deps.functions)) {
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
