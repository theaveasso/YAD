package kvraft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
)

func TestDecodeVersionRefusesUnknownHeaders(t *testing.T) {
	for _, stored := range [][]byte{nil, []byte("hello"), {0}, {3, 'x'}} {
		if _, _, err := decodeVersion(stored); !errors.Is(err, ErrStorageFormat) {
			t.Errorf("decodeVersion(%q) error = %v, want ErrStorageFormat", stored, err)
		}
	}
	if value, tombstone, err := decodeVersion(encodeVersion([]byte("v"), false)); err != nil || tombstone || string(value) != "v" {
		t.Fatalf("a value version = %q, %v, %v", value, tombstone, err)
	}
	if _, tombstone, err := decodeVersion(encodeVersion(nil, true)); err != nil || !tombstone {
		t.Fatalf("a tombstone = %v, %v", tombstone, err)
	}
}

func TestPreMVCCSnapshotIsRefused(t *testing.T) {
	type preMVCCSnapshot struct {
		Pairs []kv.KV
		State groupState
	}
	var buffer bytes.Buffer
	old := preMVCCSnapshot{Pairs: []kv.KV{{Key: storageKey(0, []byte("k"), 0), Value: []byte("hello")}}, State: newStandaloneState()}
	if err := gob.NewEncoder(&buffer).Encode(old); err != nil {
		t.Fatal(err)
	}
	if err := CheckSnapshot(buffer.Bytes()); !errors.Is(err, ErrStorageFormat) {
		t.Fatalf("CheckSnapshot of a pre-M8 snapshot = %v, want ErrStorageFormat", err)
	}
	if _, err := restoreSnapshot(memstore.New(), buffer.Bytes()); !errors.Is(err, ErrStorageFormat) {
		t.Fatalf("restoreSnapshot of a pre-M8 snapshot = %v, want ErrStorageFormat", err)
	}
	server := newStandaloneBareServer()
	put(server, tagged+"x", "1", 0, 0)
	current, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckSnapshot(current); err != nil {
		t.Fatalf("CheckSnapshot of a current snapshot: %v", err)
	}
}

func TestServerStartsFromAnEmptyStoreWithoutASnapshot(t *testing.T) {
	store := memstore.New()
	store.Put(storageKey(0, []byte("left-over"), 5), encodeVersion([]byte("from a log entry"), false))
	store.Put([]byte("pre-M8 key"), []byte("hello"))
	server := NewServer(nil, store, make(chan raft.ApplyMsg), raft.NewMemoryPersister(), ServerOptions{})
	t.Cleanup(server.Close)
	if pairs, _ := store.Scan(nil, nil); len(pairs) != 0 {
		t.Fatalf("with no Raft snapshot the log is replayed from entry 1, so the store must start empty; it holds %d pairs", len(pairs))
	}
}
