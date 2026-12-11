package kvraft

import (
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
)

type batchCountingStore struct {
	kv.Store
	batches int
}

func (store *batchCountingStore) WriteBatch(puts []kv.KV, deletes [][]byte) error {
	store.batches++
	for _, pair := range puts {
		if err := store.Put(pair.Key, pair.Value); err != nil {
			return err
		}
	}
	for _, key := range deletes {
		if err := store.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

func TestWriteAllUsesOneBatchWhenTheStoreHasIt(t *testing.T) {
	store := &batchCountingStore{Store: memstore.New()}
	store.Put([]byte("gone"), []byte("x"))
	puts := []kv.KV{{Key: []byte("a"), Value: []byte("1")}, {Key: []byte("b"), Value: []byte("2")}}
	if err := writeAll(store, puts, [][]byte{[]byte("gone")}); err != nil {
		t.Fatal(err)
	}
	if store.batches != 1 {
		t.Fatalf("%d batches, want 1", store.batches)
	}
	if value, _ := store.Get([]byte("b")); string(value) != "2" {
		t.Fatalf("b = %q", value)
	}
	if _, err := store.Get([]byte("gone")); err != kv.ErrNotFound {
		t.Fatalf("gone: %v", err)
	}
}

func TestWriteAllFallsBackToSingleWrites(t *testing.T) {
	store := memstore.New()
	if err := writeAll(store, []kv.KV{{Key: []byte("a"), Value: []byte("1")}}, nil); err != nil {
		t.Fatal(err)
	}
	if value, _ := store.Get([]byte("a")); string(value) != "1" {
		t.Fatalf("a = %q", value)
	}
}
