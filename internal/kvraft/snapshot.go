package kvraft

import (
	"bytes"
	"encoding/gob"

	"github.com/theaveasso/YAD/internal/kv"
)

type storeSnapshot struct {
	Pairs        []kv.KV
	LastSequence map[uint64]uint64
}

func encodeSnapshot(store kv.Store, lastSequence map[uint64]uint64) ([]byte, error) {
	pairs, err := store.Scan(nil, nil)
	if err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(storeSnapshot{Pairs: pairs, LastSequence: lastSequence}); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func restoreSnapshot(store kv.Store, data []byte) (map[uint64]uint64, error) {
	var snapshot storeSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot); err != nil {
		return nil, err
	}
	existing, err := store.Scan(nil, nil)
	if err != nil {
		return nil, err
	}
	current := make(map[string][]byte, len(existing))
	for _, pair := range existing {
		current[string(pair.Key)] = pair.Value
	}
	for _, pair := range snapshot.Pairs {
		value, found := current[string(pair.Key)]
		delete(current, string(pair.Key))
		if found && bytes.Equal(value, pair.Value) {
			continue
		}
		if err := store.Put(pair.Key, pair.Value); err != nil {
			return nil, err
		}
	}
	for leftover := range current {
		if err := store.Delete([]byte(leftover)); err != nil {
			return nil, err
		}
	}
	if snapshot.LastSequence == nil {
		snapshot.LastSequence = map[uint64]uint64{}
	}
	return snapshot.LastSequence, nil
}

// CheckSnapshot reports whether data decodes as a store snapshot.
func CheckSnapshot(data []byte) error {
	var snapshot storeSnapshot
	return gob.NewDecoder(bytes.NewReader(data)).Decode(&snapshot)
}
