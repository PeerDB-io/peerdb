package ddl

import (
	"fmt"
	"maps"
	"slices"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// diffSequenceOwnership reproduces ALTER SEQUENCE ... OWNED BY for the (non-identity) sequences
// the table's defaults use. A standalone ALTER SEQUENCE message does not carry the table, so
// this runs when the next message on the table shows the ownership changed.
func (d *tableDiff) diffSequenceOwnership() {
	owner := func(q *SequenceState) (int16, bool) {
		if q.OwnedBy == nil || q.OwnedBy.TableOID != d.post.OID {
			return 0, false
		}
		return q.OwnedBy.Attnum, true
	}
	preOwner := make(map[OID]*SequenceState)
	for i := range d.pre.DependsOn.Sequences {
		preOwner[d.pre.DependsOn.Sequences[i].OID] = &d.pre.DependsOn.Sequences[i]
	}
	cols := columnsByAttnum(d.post.Columns)
	for i := range d.post.DependsOn.Sequences {
		q := &d.post.DependsOn.Sequences[i]
		if q.Identity {
			continue
		}
		attnum, owned := owner(q)
		var preAttnum int16
		preOwned := false
		if p, ok := preOwner[q.OID]; ok {
			preAttnum, preOwned = owner(p)
		}
		if owned == preOwned && attnum == preAttnum {
			continue
		}
		if !owned {
			d.emit(phaseOther, Statement{
				SQL:          fmt.Sprintf("ALTER SEQUENCE %s OWNED BY NONE", q.QName),
				OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
			})
			continue
		}
		col, ok := cols[attnum]
		if !ok || d.excluded(col.Name) || d.reserved(col.Name) {
			continue
		}
		d.emit(phaseOther, Statement{
			SQL:          fmt.Sprintf("ALTER SEQUENCE %s OWNED BY %s.%s", q.QName, d.dest, qi(col.Name)),
			OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}

func sequenceParams(q *SequenceState) string {
	cycle := " NO CYCLE"
	if q.Cycle {
		cycle = " CYCLE"
	}
	return fmt.Sprintf(" AS %s INCREMENT BY %d MINVALUE %d MAXVALUE %d START WITH %d CACHE %d%s",
		q.Type, q.Increment, q.Min, q.Max, q.Start, q.Cache, cycle)
}

// planStandaloneSequences changes the managed sequences the message changes: renamed and moved
// from their stored name first, so the parameters apply to the sequence under its new name.
func (p *planner) planStandaloneSequences() {
	seen := make(map[OID]bool)
	for i := range p.msg.Sequences {
		q := &p.msg.Sequences[i]
		pre, managed := p.msg.managedSequences[q.OID]
		if seen[q.OID] || q.Identity || !managed {
			continue
		}
		seen[q.OID] = true
		rel := func(name string) *ObjectRef { return &ObjectRef{Kind: KindRelation, Name: name} }
		cur := pre.QName
		if pre.Name != q.Name {
			renamed := common.QualifiedTable{Namespace: pre.Schema, Table: q.Name}.String()
			p.standalone = append(p.standalone, Statement{
				SQL: "ALTER SEQUENCE " + cur + " RENAME TO " + qi(q.Name), OnlyIfExists: rel(cur), OnlyIfMissing: rel(renamed),
			})
			cur = renamed
		}
		if pre.Schema != q.Schema {
			p.standalone = append(p.standalone, Statement{
				SQL: "ALTER SEQUENCE " + cur + " SET SCHEMA " + qi(q.Schema), OnlyIfExists: rel(cur), OnlyIfMissing: rel(q.QName),
			})
		}
		p.standalone = append(p.standalone, Statement{SQL: "ALTER SEQUENCE " + q.QName + sequenceParams(q), OnlyIfExists: rel(q.QName)})
	}
}

// ensureSequences creates the sequences mirrored tables' defaults use, when the destination
// lacks them.
func (p *planner) ensureSequences() {
	for _, oid := range slices.Sorted(maps.Keys(p.deps.sequences)) {
		q := p.deps.sequences[oid]
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE SEQUENCE IF NOT EXISTS " + q.QName + sequenceParams(q),
			OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}
