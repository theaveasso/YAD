package lsm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kv/storetest"
)

func openTestDB(t *testing.T, directory string, options Options) *DB {
	t.Helper()
	db, err := Open(directory, options)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func testOptions(memtableBytes int) Options {
	return Options{MemtableBytes: memtableBytes, L0CompactionTrigger: 1000, SyncWrites: false}
}

// forceFlush flushes the memtable now, whatever its size.
func (db *DB) forceFlush(t *testing.T) {
	t.Helper()
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.flushLocked(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

func tableFiles(t *testing.T, directory string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(directory, "*.sst"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func mustGet(t *testing.T, db *DB, key, want string) {
	t.Helper()
	got, err := db.Get([]byte(key))
	if err != nil || string(got) != want {
		t.Fatalf("Get(%q) = %q, %v; want %q", key, got, err, want)
	}
}

func TestDBConformance(t *testing.T) {
	open := func(t *testing.T, directory string) kv.Store {
		return openTestDB(t, directory, testOptions(1<<20))
	}
	storetest.Run(t, func(t *testing.T) kv.Store { return open(t, t.TempDir()) })
	storetest.RunPersistent(t, open)
}

func TestDBFlushThenGet(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, testOptions(1024))
	defer db.Close()
	for number := range 500 {
		key := fmt.Sprintf("key%04d", number)
		if err := db.Put([]byte(key), []byte("value-"+key)); err != nil {
			t.Fatal(err)
		}
	}
	if files := tableFiles(t, directory); len(files) < 2 {
		t.Fatalf("%d .sst files after 500 writes with a 1 KiB memtable, want >= 2", len(files))
	}
	for number := range 500 {
		key := fmt.Sprintf("key%04d", number)
		mustGet(t, db, key, "value-"+key)
	}
}

// Review Focus #5: the same key in three different tables.
func TestDBOverwriteAcrossFlushes(t *testing.T) {
	db := openTestDB(t, t.TempDir(), testOptions(1<<20))
	defer db.Close()
	for _, version := range []string{"v1", "v2", "v3"} {
		db.Put([]byte("a"), []byte(version))
		db.Put([]byte("filler-"+version), []byte("x"))
		db.forceFlush(t)
	}
	mustGet(t, db, "a", "v3")

	pairs, err := db.Scan([]byte("a"), []byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 1 || string(pairs[0].Value) != "v3" {
		t.Fatalf("Scan(a..b) = %v, want exactly one a=v3", pairs)
	}
}

// Review Focus #2 (first half): a newer tombstone hides an older table's value.
func TestDBDeleteShadowsFlushed(t *testing.T) {
	db := openTestDB(t, t.TempDir(), testOptions(1<<20))
	defer db.Close()
	db.Put([]byte("a"), []byte("1"))
	db.forceFlush(t)
	db.Delete([]byte("a"))
	if _, err := db.Get([]byte("a")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(a) with tombstone in memtable = %v, want ErrNotFound", err)
	}
	db.forceFlush(t)
	if _, err := db.Get([]byte("a")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(a) with tombstone in newer table = %v, want ErrNotFound", err)
	}
}

// Review Focus #1: a crash leaves a torn WAL tail; reopen must recover and
// later writes must survive the next reopen.
func TestDBTornWALOnOpen(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, testOptions(1<<20))
	for number := range 10 {
		db.Put([]byte(fmt.Sprintf("early%02d", number)), []byte("x"))
	}
	db.Close()

	walPath := filepath.Join(directory, walFileName)
	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	os.Truncate(walPath, info.Size()-3) // tear the last record

	db = openTestDB(t, directory, testOptions(1<<20))
	mustGet(t, db, "early00", "x")
	if _, err := db.Get([]byte("early09")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("torn record early09 = %v, want ErrNotFound", err)
	}
	db.Put([]byte("late"), []byte("y"))
	db.Close()

	db = openTestDB(t, directory, testOptions(1<<20))
	defer db.Close()
	mustGet(t, db, "early08", "x")
	mustGet(t, db, "late", "y")
}

func TestDBClosed(t *testing.T) {
	db := openTestDB(t, t.TempDir(), testOptions(1<<20))
	db.Close()
	if err := db.Put([]byte("a"), []byte("1")); !errors.Is(err, errClosed) {
		t.Fatalf("Put after Close = %v, want errClosed", err)
	}
}
