package kvraft

import (
	"testing"

	"github.com/theaveasso/YAD/internal/memstore"
)

type countingStore struct {
	*memstore.Store
	writes int
}

func (store *countingStore) Put(key, value []byte) error {
	store.writes++
	return store.Store.Put(key, value)
}

func (store *countingStore) Delete(key []byte) error {
	store.writes++
	return store.Store.Delete(key)
}

func TestRestoreSnapshotWritesOnlyTheDifference(t *testing.T) {
	source := memstore.New()
	for _, key := range []string{"a", "b", "c", "d"} {
		source.Put([]byte(key), []byte("value-"+key))
	}
	data, err := encodeSnapshot(source, stateWithClient(7, 3))
	if err != nil {
		t.Fatal(err)
	}

	target := &countingStore{Store: memstore.New()}
	for _, key := range []string{"a", "b", "c"} {
		target.Store.Put([]byte(key), []byte("value-"+key))
	}
	target.Store.Put([]byte("b"), []byte("stale"))
	target.Store.Put([]byte("gone"), []byte("not in the snapshot"))

	state, err := restoreSnapshot(target, data)
	if err != nil {
		t.Fatal(err)
	}
	if target.writes != 3 {
		t.Errorf("restore made %d writes, want 3 (fix b, add d, delete gone); unchanged keys must not be rewritten", target.writes)
	}
	pairs, _ := target.Scan(nil, nil)
	got := map[string]string{}
	for _, pair := range pairs {
		got[string(pair.Key)] = string(pair.Value)
	}
	want := map[string]string{"a": "value-a", "b": "value-b", "c": "value-c", "d": "value-d"}
	if len(got) != len(want) {
		t.Fatalf("store after restore = %v, want %v", got, want)
	}
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("store after restore = %v, want %v", got, want)
		}
	}
	if state.LastSequence[0][7] != 3 {
		t.Errorf("duplicate table = %v, want client 7 at 3", state.LastSequence[0])
	}
}

func stateWithClient(clientID, sequence uint64) groupState {
	state := newStandaloneState()
	state.LastSequence[0] = map[uint64]uint64{clientID: sequence}
	return state
}
