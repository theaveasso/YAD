package memstore_test

import (
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kv/storetest"
	"github.com/theaveasso/YAD/internal/memstore"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) kv.Store { return memstore.New() })
}

func TestFirst(t *testing.T) {
	store := memstore.New()
	for _, key := range []string{"c", "a", "e"} {
		store.Put([]byte(key), []byte("value-"+key))
	}
	pair, found, err := store.First([]byte("b"), []byte("e"))
	if err != nil || !found || string(pair.Key) != "c" || string(pair.Value) != "value-c" {
		t.Fatalf("First(b, e) = %q=%q, %v, %v; want c", pair.Key, pair.Value, found, err)
	}
	if _, found, _ := store.First([]byte("d"), []byte("e")); found {
		t.Fatal("First(d, e) found a key, want none")
	}
	if pair, found, _ := store.First([]byte("d"), nil); !found || string(pair.Key) != "e" {
		t.Fatalf("First(d, nil) = %q, %v; want e", pair.Key, found)
	}
}
