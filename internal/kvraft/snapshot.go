package kvraft

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/theaveasso/YAD/internal/kv"
)

const storageFormat = 8

type storeSnapshot struct {
	Format int
	Pairs  []kv.KV
	State  groupState
}

func encodeSnapshot(store kv.Store, state groupState) ([]byte, error) {
	pairs, err := store.Scan(nil, nil)
	if err != nil {
		return nil, err
	}
	pairs = appliedVersions(pairs, state.clocks())
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(storeSnapshot{Format: storageFormat, Pairs: pairs, State: state}); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func decodeStoreSnapshot(data []byte) (storeSnapshot, error) {
	var snapshot storeSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot); err != nil {
		return snapshot, err
	}
	if snapshot.Format != storageFormat {
		return snapshot, fmt.Errorf("%w: snapshot format %d, this server reads %d", ErrStorageFormat, snapshot.Format, storageFormat)
	}
	return snapshot, nil
}

func restoreSnapshot(store kv.Store, data []byte) (groupState, error) {
	snapshot, err := decodeStoreSnapshot(data)
	if err != nil {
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

// CheckSnapshot reports whether data decodes as a store snapshot in this version's storage format.
func CheckSnapshot(data []byte) error {
	_, err := decodeStoreSnapshot(data)
	return err
}

func wipeStore(store kv.Store) error {
	pairs, err := store.Scan(nil, nil)
	if err != nil || len(pairs) == 0 {
		return err
	}
	keys := make([][]byte, 0, len(pairs))
	for _, pair := range pairs {
		keys = append(keys, pair.Key)
	}
	return writeAll(store, nil, keys)
}
