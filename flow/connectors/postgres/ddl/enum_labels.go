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

// labelRewrite turns a former enum label in one column of a destination table's raw rows into the
// label's current name.
type labelRewrite struct {
	table  string // _peerdb_destination_table_name
	column string // key in _peerdb_data
	from   string
	to     string
}

// enumRewrites lists the rewrites the raw rows of a segment merged with these states need: one per
// former label of the enum type of each mirrored column.
func enumRewrites(states objectStates, mappings []*protos.TableMapping) ([]labelRewrite, error) {
	renamed := make(map[OID]formerLabels)
	for key := range states {
		if key.class != enumRenamesClass {
			continue
		}
		labels, err := states.formerLabels(key.oid)
		if err != nil {
			return nil, err
		}
		renamed[key.oid] = labels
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
			former, ok := renamed[col.TypeOID]
			if !ok || slices.Contains(mapping.Exclude, col.Name) {
				continue
			}
			typ, err := getState[TypeState](states, classType, col.TypeOID)
			if err != nil {
				return nil, err
			}
			if typ == nil {
				continue
			}
			for from, oid := range former {
				if to := slices.IndexFunc(typ.EnumLabels, func(l EnumLabel) bool { return l.OID == oid }); to >= 0 {
					rewrites = append(rewrites, labelRewrite{
						table: mapping.DestinationTableIdentifier, column: col.Name, from: from, to: typ.EnumLabels[to].Label,
					})
				}
			}
		}
	}
	return rewrites, nil
}
