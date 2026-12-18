package ddl

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

const (
	classRelation = "pg_class"
	classType     = "pg_type"
	// classFunction and classSequence states are those of the functions and sequences replicated
	// relations depended on, which replication ensured on the destination: only those are changed
	// and dropped there, not another object the destination has under the same name
	classFunction = "pg_proc"
	classSequence = "pg_sequence"
)

type objectKey struct {
	class string
	oid   OID
}

// objectStates is the stored state, as a batch's messages are planned in order. PeerDB keeps
// the last state it applied of every source relation and type a mirror's DDL described, on the
// destination in peerdb_ddl_object_state, written in the transaction that applies it. That state
// is the "before" each new message is diffed against: messages carry only the state after their
// statement. A mirror starts from the baseline message its source emits right after the
// replication slot is created.
type objectStates map[objectKey]json.RawMessage

// stateUpdate sets (or, with a nil state, removes) an object's stored state.
type stateUpdate struct {
	state json.RawMessage
	key   objectKey
}

func getState[T TableState | TypeState | FunctionState | SequenceState](s objectStates, class string, oid OID) (*T, error) {
	raw, ok := s[objectKey{class: class, oid: oid}]
	if !ok {
		return nil, nil
	}
	var state T
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("invalid stored state of %s %d: %w", class, oid, err)
	}
	return &state, nil
}

func setState[T TableState | TypeState | FunctionState | SequenceState](s objectStates, class string, oid OID, state *T) (stateUpdate, error) {
	key := objectKey{class: class, oid: oid}
	if state == nil {
		return s.remove(key), nil
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return stateUpdate{}, err
	}
	return s.store(key, raw), nil
}

func (s objectStates) store(key objectKey, raw json.RawMessage) stateUpdate {
	s[key] = raw
	return stateUpdate{key: key, state: raw}
}

func (s objectStates) remove(key objectKey) stateUpdate {
	delete(s, key)
	return stateUpdate{key: key}
}

// prepareMessage gives a message its before states from the stored ones, turns scoped and
// partial messages into complete changes, and returns the state updates applying it implies.
// A baseline message only updates the stored state.
func prepareMessage(msg *Message, states objectStates) ([]stateUpdate, error) {
	var updates []stateUpdate
	functionOID := func(f *FunctionState) OID { return f.OID }
	sequenceOID := func(q *SequenceState) OID { return q.OID }
	var droppedFunctions, droppedSequences []OID
	for i := range msg.Dropped {
		switch d := &msg.Dropped[i]; {
		case d.ClassID == classFunction:
			droppedFunctions = append(droppedFunctions, d.ObjID)
		case d.ObjectType == "sequence":
			droppedSequences = append(droppedSequences, d.ObjID)
		}
	}
	var err error
	if msg.managedFunctions, err = managedStates[FunctionState](states, classFunction,
		append(oidsOf(msg.Functions, functionOID), droppedFunctions...)); err != nil {
		return nil, err
	}
	if msg.managedSequences, err = managedStates[SequenceState](states, classSequence,
		append(oidsOf(msg.Sequences, sequenceOID), droppedSequences...)); err != nil {
		return nil, err
	}

	switch msg.Scope {
	case ScopeACL:
		if err := addACLChanges(msg, states); err != nil {
			return nil, err
		}
	case ScopeIndex:
		// only the indexes the statement created: the rest of the table state may be stale
		created := createdIndexes(msg)
		for i := range msg.Tables {
			change := &msg.Tables[i]
			pre, err := getState[TableState](states, classRelation, change.OID)
			if err != nil {
				return nil, err
			}
			if pre == nil || change.Post == nil {
				continue
			}
			post, err := copyTableState(pre)
			if err != nil {
				return nil, err
			}
			change.Pre = pre
			for _, idx := range change.Post.Indexes {
				if _, ok := created[idx.OID]; !ok {
					continue
				}
				// CREATE INDEX CONCURRENTLY releases its table lock before its trigger runs, so DDL that
				// committed meanwhile can stream first and describe the index as not yet valid: this
				// message's copy replaces it
				if j := slices.IndexFunc(post.Indexes, func(i Index) bool { return i.OID == idx.OID }); j >= 0 {
					post.Indexes[j] = idx
				} else {
					post.Indexes = append(post.Indexes, idx)
				}
			}
			change.Post = post
		}
	}

	// A dropped index (DROP INDEX) leaves its table behind without the source describing it;
	// the stored state says which table it belonged to. One DROP INDEX can drop several indexes
	// of a table.
	droppedIndexes := make(map[OID]struct{})
	for i := range msg.Dropped {
		if msg.Dropped[i].ObjectType == "index" {
			droppedIndexes[msg.Dropped[i].ObjID] = struct{}{}
		}
	}
	if len(droppedIndexes) > 0 {
		isDropped := func(i Index) bool {
			_, ok := droppedIndexes[i.OID]
			return ok
		}
		var tables []OID
		for key := range states {
			if key.class == classRelation && !slices.ContainsFunc(msg.Tables, func(t TableChange) bool { return t.OID == key.oid }) {
				tables = append(tables, key.oid)
			}
		}
		slices.Sort(tables)
		for _, oid := range tables {
			pre, err := getState[TableState](states, classRelation, oid)
			if err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(pre.Indexes, isDropped) {
				continue
			}
			post, err := copyTableState(pre)
			if err != nil {
				return nil, err
			}
			post.Indexes = slices.DeleteFunc(post.Indexes, isDropped)
			msg.Tables = append(msg.Tables, TableChange{OID: oid, Pre: pre, Post: post})
		}
	}

	if msg.Event != EventBaseline {
		if err := updateParents(msg, states); err != nil {
			return nil, err
		}
	}

	for i := range msg.Tables {
		change := &msg.Tables[i]
		// read before this message updates it; changes made up above already have theirs
		if change.Pre == nil {
			pre, err := getState[TableState](states, classRelation, change.OID)
			if err != nil {
				return nil, err
			}
			change.Pre = pre
		}
		if msg.Scope == "" && change.Pre != nil && change.Post != nil {
			keepUnserializedState(msg, change.Pre, change.Post)
		}
		u, err := setState(states, classRelation, change.OID, change.Post)
		if err != nil {
			return nil, err
		}
		updates = append(updates, u)
		if change.Post != nil {
			fu, err := storeDepended(states, classFunction, change.Post.DependsOn.Functions, functionOID)
			if err != nil {
				return nil, err
			}
			su, err := storeDepended(states, classSequence, change.Post.DependsOn.Sequences, sequenceOID)
			if err != nil {
				return nil, err
			}
			updates = append(append(updates, fu...), su...)
		}
	}
	fu, err := updateManaged(states, classFunction, msg.managedFunctions, msg.Functions, functionOID, droppedFunctions)
	if err != nil {
		return nil, err
	}
	su, err := updateManaged(states, classSequence, msg.managedSequences, msg.Sequences, sequenceOID, droppedSequences)
	if err != nil {
		return nil, err
	}
	updates = append(append(updates, fu...), su...)
	for i := range msg.Types {
		change := &msg.Types[i]
		pre, err := getState[TypeState](states, classType, change.OID)
		if err != nil {
			return nil, err
		}
		change.Pre = pre
		renames, err := noteEnumRenames(states, change)
		if err != nil {
			return nil, err
		}
		if renames != nil {
			updates = append(updates, *renames)
		}
		u, err := setState(states, classType, change.OID, change.Post)
		if err != nil {
			return nil, err
		}
		updates = append(updates, u)
	}
	if msg.Event == EventBaseline {
		// the starting point: nothing to apply
		msg.Tables, msg.Types = nil, nil
	}
	if err := refreshDependencies(msg, states); err != nil {
		return nil, err
	}
	return updates, nil
}

// managedStates returns the stored states of the objects among oids, before the message adds
// any: the ones replication manages.
func managedStates[T FunctionState | SequenceState](states objectStates, class string, oids []OID) (map[OID]*T, error) {
	managed := make(map[OID]*T)
	for _, oid := range oids {
		state, err := getState[T](states, class, oid)
		if err != nil {
			return nil, err
		}
		if state != nil {
			managed[oid] = state
		}
	}
	return managed, nil
}

// storeDepended stores the objects a relation depends on that have no stored state. A stored
// state is newer than the relation's copy, which the source reads without locking the object.
func storeDepended[T FunctionState | SequenceState](states objectStates, class string, deps []T, oid func(*T) OID) ([]stateUpdate, error) {
	var updates []stateUpdate
	for i := range deps {
		if _, ok := states[objectKey{class: class, oid: oid(&deps[i])}]; ok {
			continue
		}
		u, err := setState(states, class, oid(&deps[i]), &deps[i])
		if err != nil {
			return nil, err
		}
		updates = append(updates, u)
	}
	return updates, nil
}

// updateManaged stores the new state of the managed objects a message changes, and forgets the
// managed objects it drops.
func updateManaged[T FunctionState | SequenceState](
	states objectStates, class string, managed map[OID]*T, posts []T, oid func(*T) OID, dropped []OID,
) ([]stateUpdate, error) {
	var updates []stateUpdate
	for i := range posts {
		if _, ok := managed[oid(&posts[i])]; !ok {
			continue
		}
		u, err := setState(states, class, oid(&posts[i]), &posts[i])
		if err != nil {
			return nil, err
		}
		updates = append(updates, u)
	}
	for _, d := range dropped {
		if _, ok := managed[d]; ok {
			updates = append(updates, states.remove(objectKey{class: class, oid: d}))
		}
	}
	return updates, nil
}

// updateParents adds a change of the stored parent to messages that move a child into or out of
// it and do not describe the parent: CREATE TABLE ... PARTITION OF, [NO] INHERIT, DROP TABLE and
// renames report only the child. The parent's list of children is what the planner diffs.
func updateParents(msg *Message, states objectStates) error {
	described := make(map[OID]int, len(msg.Tables))
	for i, tc := range msg.Tables {
		described[tc.OID] = i
	}
	synthesized := make(map[OID]bool)
	for i := range len(msg.Tables) {
		if synthesized[msg.Tables[i].OID] {
			continue
		}
		child := msg.Tables[i]
		pre := child.Pre
		if pre == nil {
			var err error
			if pre, err = getState[TableState](states, classRelation, child.OID); err != nil {
				return err
			}
		}
		var parents []OID
		for _, state := range []*TableState{pre, child.Post} {
			if state == nil {
				continue
			}
			for _, ref := range state.Parents {
				if !slices.Contains(parents, ref.OID) {
					parents = append(parents, ref.OID)
				}
			}
		}
		for _, parent := range parents {
			j, ok := described[parent]
			if ok && !synthesized[parent] {
				continue // the source described it as the statement left it
			}
			var current *TableState
			if ok {
				current = msg.Tables[j].Post
			} else {
				stored, err := getState[TableState](states, classRelation, parent)
				if err != nil {
					return err
				}
				if stored == nil {
					continue
				}
				if current, err = copyTableState(stored); err != nil {
					return err
				}
				msg.Tables = append(msg.Tables, TableChange{OID: parent, Pre: stored, Post: current})
				j = len(msg.Tables) - 1
				described[parent], synthesized[parent] = j, true
			}
			children := slices.DeleteFunc(slices.Clone(current.Children), func(c ChildRef) bool { return c.OID == child.OID })
			if child.Post != nil && slices.ContainsFunc(child.Post.Parents, func(r RelRef) bool { return r.OID == parent }) {
				children = append(children, ChildRef{
					OID: child.OID, Schema: child.Post.Schema, Name: child.Post.Name, Bound: child.Post.PartitionBound,
				})
				slices.SortFunc(children, func(a, b ChildRef) int { return cmp.Compare(a.OID, b.OID) })
			}
			current.Children = children
		}
	}
	// a parent whose children did not change needs no change
	msg.Tables = slices.DeleteFunc(msg.Tables, func(tc TableChange) bool {
		return synthesized[tc.OID] && slices.EqualFunc(tc.Pre.Children, tc.Post.Children, func(a, b ChildRef) bool {
			return a.OID == b.OID && a.Schema == b.Schema && a.Name == b.Name && eqPtr(a.Bound, b.Bound)
		})
	})
	return nil
}

// refreshDependencies replaces the types a message's relations depend on with their stored
// state. The source reads dependencies without locking them, so a statement can read a type
// before another transaction changes it (ALTER TYPE ... RENAME VALUE) and commit after it: its
// snapshot is then older than the stream, and ensuring it would bring back what the change
// removed. The stored state has every change that committed before the message, so it is never
// older than the snapshot.
func refreshDependencies(msg *Message, states objectStates) error {
	for i := range msg.Tables {
		post := msg.Tables[i].Post
		if post == nil {
			continue
		}
		for j := range post.DependsOn.Types {
			dep := &post.DependsOn.Types[j]
			stored, err := getState[TypeState](states, classType, dep.OID)
			if err != nil {
				return err
			}
			if stored != nil {
				*dep = *stored
			}
		}
	}
	return nil
}

// keepUnserializedState keeps, in a message's post state, the stored state of what DDL on the
// table can change without being ordered against the message. For a message from a REPEATABLE
// READ or SERIALIZABLE transaction, that is the indexes: its snapshot can predate a CREATE INDEX
// or DROP INDEX (neither is ordered with other DDL), so it only changes the indexes its own
// statement created, altered, dropped or rebuilt.
func keepUnserializedState(msg *Message, pre, post *TableState) {
	keepACL(pre, post)
	if !msg.Snapshot {
		return
	}
	own := createdIndexes(msg)
	dropped := make(map[OID]struct{})
	for i := range msg.Dropped {
		if msg.Dropped[i].ObjectType == "index" {
			dropped[msg.Dropped[i].ObjID] = struct{}{}
		}
	}
	// ALTER TABLE rebuilds the indexes on a column whose type it changes, with new OIDs and the
	// same names
	rebuilds := strings.HasPrefix(msg.Tag, "ALTER TABLE")
	indexes := make([]Index, 0, len(pre.Indexes))
	taken := make(map[OID]struct{})
	for _, stored := range pre.Indexes {
		if _, ok := dropped[stored.OID]; ok {
			continue
		}
		j := slices.IndexFunc(post.Indexes, func(i Index) bool { return i.OID == stored.OID })
		if j < 0 && rebuilds {
			j = slices.IndexFunc(post.Indexes, func(i Index) bool {
				_, seen := taken[i.OID]
				return i.Name == stored.Name && !seen
			})
		}
		if j < 0 {
			// absent from a snapshot that predates it: still there
			indexes = append(indexes, stored)
			continue
		}
		indexes = append(indexes, post.Indexes[j])
		taken[post.Indexes[j].OID] = struct{}{}
	}
	for _, idx := range post.Indexes {
		if _, ok := taken[idx.OID]; ok {
			continue
		}
		// the statement's own new indexes, and those backing its constraints (which the
		// constraints' diff handles); any other is one the snapshot still sees after a DROP INDEX
		if _, ok := own[idx.OID]; ok || idx.ConstraintOID != nil {
			indexes = append(indexes, idx)
		}
	}
	post.Indexes = indexes
}

func createdIndexes(msg *Message) map[OID]struct{} {
	created := make(map[OID]struct{})
	for _, cmd := range msg.Commands {
		if cmd.ObjectType == "index" && cmd.ObjID != nil {
			created[*cmd.ObjID] = struct{}{}
		}
	}
	return created
}

func oidsOf[T FunctionState | SequenceState](items []T, oid func(*T) OID) []OID {
	oids := make([]OID, 0, len(items))
	for i := range items {
		oids = append(oids, oid(&items[i]))
	}
	return oids
}

// EventBaseline is the event of the message describing what a mirror starts from.
const EventBaseline = "baseline"

func copyTableState(s *TableState) (*TableState, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var c TableState
	return &c, json.Unmarshal(raw, &c)
}
