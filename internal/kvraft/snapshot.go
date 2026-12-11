package kvraft

import (
	"bytes"
	"encoding/gob"

	"github.com/theaveasso/YAD/internal/kv"
)

type storeSnapshot struct {
	Pairs []kv.KV
	State groupState
}

func encodeSnapshot(store kv.Store, state groupState) ([]byte, error) {
	pairs, err := store.Scan(nil, nil)
	if err != nil {
		return nil, err
	}
	pairs = appliedVersions(pairs, state.clocks())
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(storeSnapshot{Pairs: pairs, State: state}); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func restoreSnapshot(store kv.Store, data []byte) (groupState, error) {
	var snapshot storeSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot); err != nil {
		return groupState{}, err
	}
	existing, err := store.Scan(nil, nil)
	if err != nil {
		return groupState{}, err
	}
	current := make(map[string][]byte, len(existing))
	for _, pair := range existing {
		current[string(pair.Key)] = pair.Value
	}
	var puts []kv.KV
	for _, pair := range snapshot.Pairs {
		value, found := current[string(pair.Key)]
		delete(current, string(pair.Key))
		if found && bytes.Equal(value, pair.Value) {
			continue
		}
		puts = append(puts, pair)
	}
	deletes := make([][]byte, 0, len(current))
	for leftover := range current {
		deletes = append(deletes, []byte(leftover))
	}
	if err := writeAll(store, puts, deletes); err != nil {
		return groupState{}, err
	}
	if snapshot.State.Current.Groups == nil {
		snapshot.State.Current.Groups = map[int][]string{}
	}
	return snapshot.State, nil
}

// CheckSnapshot reports whether data decodes as a store snapshot.
func CheckSnapshot(data []byte) error {
	var snapshot storeSnapshot
	return gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot)
}
