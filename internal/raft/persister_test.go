package raft

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestFilePersisterRoundTrip(t *testing.T) {
	dir := t.TempDir()
	persister, err := NewFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	if state, _ := persister.ReadState(); len(state) != 0 {
		t.Fatalf("fresh persister has state %q", state)
	}
	if err := persister.Save([]byte("state-1"), []byte("snapshot-1")); err != nil {
		t.Fatal(err)
	}
	if err := persister.Save([]byte("state-2"), nil); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	state, _ := reopened.ReadState()
	snapshot, _ := reopened.ReadSnapshot()
	if !bytes.Equal(state, []byte("state-2")) || !bytes.Equal(snapshot, []byte("snapshot-1")) {
		t.Fatalf("reopened: state %q snapshot %q, want state-2 and snapshot-1 (nil snapshot keeps the old one)", state, snapshot)
	}
	if reopened.StateSize() != len("state-2") {
		t.Fatalf("StateSize = %d", reopened.StateSize())
	}
}

func TestFilePersisterIgnoresPartialWrite(t *testing.T) {
	dir := t.TempDir()
	persister, err := NewFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := persister.Save([]byte("good"), nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, persistedFileName+".tmp"), []byte("half-written garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewFilePersister(dir)
	if err != nil {
		t.Fatalf("a leftover .tmp file broke recovery: %v", err)
	}
	if state, _ := reopened.ReadState(); !bytes.Equal(state, []byte("good")) {
		t.Fatalf("state = %q, want the last complete save %q", state, "good")
	}
}

func TestMemoryPersisterCopyIsIndependent(t *testing.T) {
	original := NewMemoryPersister()
	original.Save([]byte("before"), nil)
	copied := original.Copy()
	original.Save([]byte("after-crash"), nil)
	if state, _ := copied.ReadState(); !bytes.Equal(state, []byte("before")) {
		t.Fatalf("copy changed to %q: a crashed node's late writes must not reach its restarted self", state)
	}
}
