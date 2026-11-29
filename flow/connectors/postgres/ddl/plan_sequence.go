package ddl

import (
	"fmt"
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

func (p *planner) planStandaloneSequences() {
	seen := make(map[OID]bool)
	for i := range p.msg.Sequences {
		q := &p.msg.Sequences[i]
		if seen[q.OID] || q.Identity {
			continue
		}
		seen[q.OID] = true
		p.standalone = append(p.standalone, Statement{
			SQL:          "ALTER SEQUENCE " + q.QName + sequenceParams(q),
			OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}

// ensureSequences creates the sequences mirrored tables' defaults use, when the destination
// lacks them.
func (p *planner) ensureSequences() {
	for _, oid := range sortedKeys(p.deps.sequences) {
		q := p.deps.sequences[oid]
		p.ensure = append(p.ensure, Statement{
			SQL:           "CREATE SEQUENCE IF NOT EXISTS " + q.QName + sequenceParams(q),
			OnlyIfMissing: &ObjectRef{Kind: KindRelation, Name: q.QName},
		})
	}
}

func dropSequence(d *DroppedObject) Statement {
	return Statement{
		SQL:          "DROP SEQUENCE IF EXISTS " + d.Identity,
		OnlyIfExists: &ObjectRef{Kind: KindRelation, Name: d.Identity},
	}
}
