package ddl

import (
	"strings"
)

func (d *tableDiff) trgRef(name string) *ObjectRef { return subRef(KindTrigger, d.dest, name) }

// commandCreated reports whether the message's own statement created (or replaced) the object.
func (p *planner) commandCreated(classID string, oid OID) bool {
	for i := range p.msg.Commands {
		c := &p.msg.Commands[i]
		if c.ClassID != nil && *c.ClassID == classID && c.ObjID != nil && *c.ObjID == oid {
			return true
		}
	}
	return false
}

// normTriggerDef makes trigger definitions comparable across renames of the trigger and of the
// table.
func normTriggerDef(def, name, qname string) string {
	for _, form := range []string{qi(name), name} {
		if s, ok := strings.CutPrefix(def, "CREATE TRIGGER "+form+" "); ok {
			def = "CREATE TRIGGER ? " + s
			break
		}
		if s, ok := strings.CutPrefix(def, "CREATE CONSTRAINT TRIGGER "+form+" "); ok {
			def = "CREATE CONSTRAINT TRIGGER ? " + s
			break
		}
	}
	return strings.Replace(def, " ON "+qname+" ", " ON ? ", 1)
}

// destinationTriggerMode is the destination's enable mode for a source trigger's. Normalize runs
// under session_replication_role = replica, where ENABLE REPLICA and ENABLE ALWAYS triggers fire,
// and the stream already has what a source trigger did: firing it again would do it twice. So
// ALWAYS becomes ENABLE, which still fires for the destination's own writes as on the source, and
// REPLICA becomes DISABLE, as the source does not fire it for its own writes either.
func destinationTriggerMode(enabled string) (string, bool) {
	switch enabled {
	case "O", "A":
		return "ENABLE", true
	case "D", "R":
		return "DISABLE", true
	default:
		return "", false
	}
}

func (d *tableDiff) diffTriggers() {
	keep := func(t *Trigger) bool { return t.InheritedFrom == nil }
	ps := pairs(filterPtrs(d.pre.Triggers, keep), filterPtrs(d.post.Triggers, keep),
		func(t *Trigger) OID { return t.OID }, func(t *Trigger) string { return t.Name })
	for _, ab := range ps {
		a, b := ab[0], ab[1]
		switch {
		case b == nil:
			d.dropTrigger(a.Name)
		case a == nil:
			d.createTrigger(b)
		case normTriggerDef(a.Def, a.Name, d.pre.QName) != normTriggerDef(b.Def, b.Name, d.post.QName) &&
			(a.OID != b.OID || d.p.commandCreated("pg_trigger", b.OID)):
			// a new oid, or CREATE OR REPLACE TRIGGER, which keeps it
			d.dropTrigger(a.Name)
			d.createTrigger(b)
		default:
			// the same oid with another definition is a change Postgres made itself (a column
			// was renamed): only renames and the enabled state are reproduced
			if a.Name != b.Name {
				d.guarded(phaseOther, d.trgRef(a.Name), d.trgRef(b.Name),
					"ALTER TRIGGER "+qi(a.Name)+" ON "+d.dest+" RENAME TO "+qi(b.Name))
			}
			if a.Enabled != b.Enabled {
				d.enableTrigger(b, a.Enabled)
			}
		}
	}
}

func (d *tableDiff) dropTrigger(name string) {
	d.emit(phaseDrop, Statement{SQL: "DROP TRIGGER IF EXISTS " + qi(name) + " ON " + d.dest})
}

func (d *tableDiff) createTrigger(t *Trigger) {
	on := " ON " + d.post.QName + " "
	if !strings.Contains(t.Def, on) {
		d.page("cannot find the table in the definition of trigger %s: %s", t.Name, t.Def)
		return
	}
	d.guarded(phaseOther, nil, d.trgRef(t.Name), strings.Replace(t.Def, on, " ON "+d.dest+" ", 1))
	d.enableTrigger(t, "O") // CREATE TRIGGER enables it
}

// enableTrigger sets a trigger's destination mode for its new source mode, when it differs from
// the one for the trigger's mode before.
func (d *tableDiff) enableTrigger(t *Trigger, before string) {
	mode, ok := destinationTriggerMode(t.Enabled)
	if !ok {
		d.page("trigger %s has an unknown enabled state %q; not applied", t.Name, t.Enabled)
		return
	}
	if was, _ := destinationTriggerMode(before); mode != was {
		d.alterGuarded(phaseOther, d.trgRef(t.Name), nil, mode+" TRIGGER "+qi(t.Name))
	}
	switch t.Enabled {
	case "A":
		d.p.notice(d.post.QName, false, "trigger %s is ENABLE ALWAYS on the source and ENABLE on the destination, "+
			"so that rows replicated to it do not fire it again", t.Name)
	case "R":
		d.p.notice(d.post.QName, false, "trigger %s is ENABLE REPLICA on the source and DISABLE on the destination, "+
			"so that rows replicated to it do not fire it again", t.Name)
	}
}
