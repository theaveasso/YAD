package lsm

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func putEntry(key, value string) Entry {
	return Entry{Key: []byte(key), Value: []byte(value), Kind: KindPut}
}

func TestSkiplistGetMissing(t *testing.T) {
	list := NewSkiplist(1)
	if _, ok := list.Get([]byte("nope")); ok {
		t.Fatal("Get on empty list returned ok=true")
	}
	list.Set(putEntry("b", "2"))
	for _, missingKey := range []string{"a", "c", "bb"} {
		if _, ok := list.Get([]byte(missingKey)); ok {
			t.Errorf("Get(%q) ok=true, want false", missingKey)
		}
	}
}

func TestSkiplistOrder(t *testing.T) {
	list := NewSkiplist(42)
	random := rand.New(rand.NewPCG(7, 0))
	var insertedKeys []string
	for _, number := range random.Perm(1000) {
		key := fmt.Sprintf("key%04d", number)
		insertedKeys = append(insertedKeys, key)
		list.Set(putEntry(key, "v"+key))
	}
	if list.Len() != 1000 {
		t.Fatalf("Len() = %d, want 1000", list.Len())
	}

	slices.Sort(insertedKeys)
	iterator := list.Iter()
	position := 0
	for iterator.Next() {
		entry := iterator.Entry()
		if position >= len(insertedKeys) || string(entry.Key) != insertedKeys[position] {
			t.Fatalf("Iter position %d = %q, want %q", position, entry.Key, insertedKeys[position])
		}
		position++
	}
	if position != 1000 {
		t.Fatalf("Iter yielded %d entries, want 1000", position)
	}

	for _, key := range insertedKeys {
		entry, ok := list.Get([]byte(key))
		if !ok || string(entry.Value) != "v"+key {
			t.Fatalf("Get(%q) = %q, %v", key, entry.Value, ok)
		}
	}
}

func TestSkiplistReplace(t *testing.T) {
	list := NewSkiplist(1)
	list.Set(putEntry("a", "1"))
	list.Set(putEntry("a", "22"))
	entry, ok := list.Get([]byte("a"))
	if !ok || string(entry.Value) != "22" {
		t.Fatalf("Get(a) = %q, %v; want 22", entry.Value, ok)
	}
	if list.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", list.Len())
	}
	if list.SizeBytes() != len("a")+len("22") {
		t.Fatalf("SizeBytes() = %d, want %d (old value must not be counted)", list.SizeBytes(), 3)
	}
}

func TestSkiplistTombstone(t *testing.T) {
	list := NewSkiplist(1)
	list.Set(putEntry("a", "1"))
	list.Set(Entry{Key: []byte("a"), Kind: KindDelete})
	entry, ok := list.Get([]byte("a"))
	if !ok || entry.Kind != KindDelete {
		t.Fatalf("Get(a) = kind %v, ok %v; want KindDelete, true", entry.Kind, ok)
	}
}

func TestSkiplistCopiesInput(t *testing.T) {
	list := NewSkiplist(1)
	key, value := []byte("a"), []byte("x")
	list.Set(Entry{Key: key, Value: value, Kind: KindPut})
	key[0], value[0] = 'z', 'y'
	entry, ok := list.Get([]byte("a"))
	if !ok || !bytes.Equal(entry.Value, []byte("x")) {
		t.Fatalf("Get(a) = %q, %v; Set must copy key and value", entry.Value, ok)
	}
}
