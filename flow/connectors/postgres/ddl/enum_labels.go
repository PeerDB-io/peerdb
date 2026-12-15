package ddl

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
)

const enumRenamesClass = "enum_renames"

// formerLabels maps an enum type's former label names to the OID of the label now.
type formerLabels map[string]OID

func (s objectStates) formerLabels(typ OID) (formerLabels, error) {
	raw, ok := s[objectKey{class: enumRenamesClass, oid: typ}]
	if !ok {
		return nil, nil
	}
	var labels formerLabels
	if err := json.Unmarshal(raw, &labels); err != nil {
		return nil, fmt.Errorf("invalid stored former labels of type %d: %w", typ, err)
	}
	return labels, nil
}

// noteEnumRenames updates the former labels of the type a message changed.
func noteEnumRenames(states objectStates, change *TypeChange) (*stateUpdate, error) {
	key := objectKey{class: enumRenamesClass, oid: change.OID}
	former, err := states.formerLabels(change.OID)
	if err != nil {
		return nil, err
	}
	updated := maps.Clone(former)
	if updated == nil {
		updated = make(formerLabels)
	}
	if post := change.Post; post == nil || post.TypType != "e" {
		clear(updated)
	} else {
		if pre := change.Pre; pre != nil {
			for _, before := range pre.EnumLabels {
				idx := slices.IndexFunc(post.EnumLabels, func(l EnumLabel) bool { return l.OID == before.OID })
				if idx >= 0 && post.EnumLabels[idx].Label != before.Label {
					updated[before.Label] = before.OID
				}
			}
		}
		maps.DeleteFunc(updated, func(name string, oid OID) bool {
			return slices.ContainsFunc(post.EnumLabels, func(l EnumLabel) bool { return l.Label == name }) ||
				!slices.ContainsFunc(post.EnumLabels, func(l EnumLabel) bool { return l.OID == oid })
		})
	}
	if maps.Equal(former, updated) {
		return nil, nil
	}
	if len(updated) == 0 {
		u := states.remove(key)
		return &u, nil
	}
	raw, err := json.Marshal(updated)
	if err != nil {
		return nil, err
	}
	u := states.store(key, raw)
	return &u, nil
}

// reusedLabelNotices page for each former label of an enum type that a message makes a label of
// the type again, by ADD VALUE or by renaming another label to it. A row decoded with that name
// from then on may be from a transaction that began before the first rename and wrote the former
// label, or one that wrote the new label, and text alone cannot tell them apart: it is merged as
// written, so the first kind diverges from the source.
func reusedLabelNotices(states objectStates, msg *Message) ([]Notice, error) {
	var notices []Notice
	for i := range msg.Types {
		post := msg.Types[i].Post
		if post == nil || post.TypType != "e" {
			continue
		}
		former, err := states.formerLabels(post.OID)
		if err != nil {
			return nil, err
		}
		for _, l := range post.EnumLabels {
			oid, ok := former[l.Label]
			if !ok || oid == l.OID {
				continue // renamed back: the name means the same label again
			}
			now := slices.IndexFunc(post.EnumLabels, func(c EnumLabel) bool { return c.OID == oid })
			if now < 0 {
				continue
			}
			notices = append(notices, Notice{Object: post.QName, Page: true, Message: fmt.Sprintf(
				"enum label %q of %s was renamed to %q and is now another label of the type: rows written with %q by "+
					"transactions that began before the rename and committed after this statement are replicated with %q "+
					"instead of %q; if any were in flight, resync the tables with columns of this type",
				l.Label, post.QName, post.EnumLabels[now].Label, l.Label, l.Label, post.EnumLabels[now].Label)})
		}
	}
	return notices, nil
}

// labelRewrite turns a former enum label in one column of a destination table's raw rows into the
// label's current name.
type labelRewrite struct {
	table  string // _peerdb_destination_table_name
	column string // key in _peerdb_data
	from   string
	to     string
	array  bool // the column holds an array of the enum, in array text form
}

// enumOf returns the enum type whose labels a column of this type holds (the type itself, the
// base type of a domain, or the element type of an array of either), and whether the column holds
// an array of them. It returns false for any other type.
func enumOf(types map[OID]*TypeState, elements map[OID]OID, oid OID) (OID, bool, bool) {
	array := false
	for {
		if elem, isArray := elements[oid]; isArray {
			if array {
				return 0, false, false // an array of a domain over an array nests one array text in another
			}
			oid, array = elem, true
			continue
		}
		typ := types[oid]
		switch {
		case typ == nil:
			return 0, false, false
		case typ.TypType == "e":
			return oid, array, true
		case typ.TypType == "d" && typ.BaseTypeOID != nil:
			oid = *typ.BaseTypeOID
		default:
			return 0, false, false
		}
	}
}

// enumRewrites lists the rewrites the raw rows of a segment merged with these states need: one per
// former label of the enum type of each mirrored column.
func enumRewrites(states objectStates, mappings []*protos.TableMapping) ([]labelRewrite, error) {
	renamed := make(map[OID]formerLabels)
	types := make(map[OID]*TypeState)
	elements := make(map[OID]OID)
	for key := range states {
		switch key.class {
		case enumRenamesClass:
			labels, err := states.formerLabels(key.oid)
			if err != nil {
				return nil, err
			}
			renamed[key.oid] = labels
		case classType:
			typ, err := getState[TypeState](states, classType, key.oid)
			if err != nil {
				return nil, err
			}
			types[key.oid] = typ
			if typ.ArrayOID != 0 {
				elements[typ.ArrayOID] = key.oid
			}
		}
	}
	if len(renamed) == 0 {
		return nil, nil
	}
	var rewrites []labelRewrite
	for key := range states {
		if key.class != classRelation {
			continue
		}
		table, err := getState[TableState](states, classRelation, key.oid)
		if err != nil {
			return nil, err
		}
		idx := slices.IndexFunc(mappings, func(tm *protos.TableMapping) bool {
			return tm.SourceTableIdentifier == table.Schema+"."+table.Name
		})
		if idx < 0 {
			continue
		}
		mapping := mappings[idx]
		for i := range table.Columns {
			col := &table.Columns[i]
			enum, array, ok := enumOf(types, elements, col.TypeOID)
			if !ok || slices.Contains(mapping.Exclude, col.Name) {
				continue
			}
			typ := types[enum]
			for from, oid := range renamed[enum] {
				if to := slices.IndexFunc(typ.EnumLabels, func(l EnumLabel) bool { return l.OID == oid }); to >= 0 {
					rewrites = append(rewrites, labelRewrite{
						table: mapping.DestinationTableIdentifier, column: col.Name, from: from, to: typ.EnumLabels[to].Label,
						array: array,
					})
				}
			}
		}
	}
	return rewrites, nil
}
