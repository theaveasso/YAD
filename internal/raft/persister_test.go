package raft

import (
	"bytes"
	"encoding/gob"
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

func mustFilePersister(t *testing.T, dir string) *FilePersister {
	t.Helper()
	persister, err := NewFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	return persister
}

func mustSave(t *testing.T, persister *FilePersister, state string, snapshot []byte) {
	t.Helper()
	if err := persister.Save([]byte(state), snapshot); err != nil {
		t.Fatal(err)
	}
}

func snapshotFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "snapshot-*"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestStateOnlySaveDoesNotRewriteTheSnapshot(t *testing.T) {
	dir := t.TempDir()
	persister := mustFilePersister(t, dir)
	mustSave(t, persister, "state-1", bytes.Repeat([]byte("s"), 1<<20))
	mustSave(t, persister, "state-2", nil)
	info, err := os.Stat(filepath.Join(dir, persistedFileName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() >= 1<<20 {
		t.Fatalf("the state file is %d bytes after a save without a snapshot: every log append rewrites the 1 MiB snapshot", info.Size())
	}
}

func TestSnapshotFileFromAnInterruptedSaveIsIgnoredAndRemoved(t *testing.T) {
	dir := t.TempDir()
	persister := mustFilePersister(t, dir)
	mustSave(t, persister, "state-1", []byte("snapshot-1"))
	orphan := filepath.Join(dir, "snapshot-00000000000000000099")
	if err := os.WriteFile(orphan, []byte("written before a crash, never named by the state"), 0o644); err != nil {
		t.Fatal(err)
	}
	reopened := mustFilePersister(t, dir)
	if snapshot, _ := reopened.ReadSnapshot(); !bytes.Equal(snapshot, []byte("snapshot-1")) {
		t.Fatalf("snapshot = %q, want the one the state names, snapshot-1", snapshot)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("the orphaned snapshot file is still there (stat: %v)", err)
	}
}

func TestOnlyTheCurrentSnapshotFileIsKept(t *testing.T) {
	dir := t.TempDir()
	persister := mustFilePersister(t, dir)
	mustSave(t, persister, "state-1", []byte("snapshot-1"))
	mustSave(t, persister, "state-2", []byte("snapshot-2"))
	mustSave(t, persister, "state-3", nil)
	if files := snapshotFiles(t, dir); len(files) != 1 {
		t.Fatalf("snapshot files on disk = %v, want only the current one", files)
	}
	if snapshot, _ := mustFilePersister(t, dir).ReadSnapshot(); !bytes.Equal(snapshot, []byte("snapshot-2")) {
		t.Fatalf("snapshot after reopen = %q, want snapshot-2", snapshot)
	}
}

func TestCorruptSnapshotFileRefusesToOpen(t *testing.T) {
	dir := t.TempDir()
	persister := mustFilePersister(t, dir)
	mustSave(t, persister, "state-1", []byte("snapshot-1"))
	files := snapshotFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("snapshot files on disk = %v, want one", files)
	}
	if err := os.WriteFile(files[0], []byte("snapshot-X"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilePersister(dir); err == nil {
		t.Fatal("a snapshot file whose bytes changed on disk opened without an error")
	}
}

type singleFileLayout struct {
	State    []byte
	Snapshot []byte
}

func TestSingleFileLayoutStillLoadsAndKeepsItsSnapshot(t *testing.T) {
	dir := t.TempDir()
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(singleFileLayout{State: []byte("old-state"), Snapshot: []byte("old-snapshot")}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, persistedFileName), buffer.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	persister := mustFilePersister(t, dir)
	if state, _ := persister.ReadState(); !bytes.Equal(state, []byte("old-state")) {
		t.Fatalf("state = %q, want old-state", state)
	}
	mustSave(t, persister, "new-state", nil)
	reopened := mustFilePersister(t, dir)
	state, _ := reopened.ReadState()
	snapshot, _ := reopened.ReadSnapshot()
	if !bytes.Equal(state, []byte("new-state")) || !bytes.Equal(snapshot, []byte("old-snapshot")) {
		t.Fatalf("after one save: state %q snapshot %q, want new-state and old-snapshot", state, snapshot)
	}
}
