package lsm

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
)

func compactionOptions() Options {
	return Options{MemtableBytes: 1024, L0CompactionTrigger: 4, SyncWrites: false}
}

func TestCompactionReducesTables(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, compactionOptions())
	defer db.Close()
	for number := range 2000 {
		key := fmt.Sprintf("key%05d", number)
		if err := db.Put([]byte(key), []byte("value-"+key)); err != nil {
			t.Fatal(err)
		}
		if len(db.tables) >= 4 {
			t.Fatalf("after write %d: %d tables, want < 4 (compaction should have run)", number, len(db.tables))
		}
	}
	if files := tableFiles(t, directory); len(files) != len(db.tables) {
		t.Fatalf("%d .sst files on disk but %d live tables: old tables not deleted", len(files), len(db.tables))
	}
	for number := range 2000 {
		key := fmt.Sprintf("key%05d", number)
		mustGet(t, db, key, "value-"+key)
	}
}

func TestCompactionDropsTombstones(t *testing.T) {
	db := openTestDB(t, t.TempDir(), compactionOptions())
	defer db.Close()
	db.Put([]byte("a"), []byte("1"))
	db.forceFlush(t)
	db.Delete([]byte("a"))
	db.forceFlush(t)
	db.Put([]byte("filler1"), []byte("x"))
	db.forceFlush(t)
	db.Put([]byte("filler2"), []byte("x"))
	db.forceFlush(t) // 4th table → compaction

	if len(db.tables) != 1 {
		t.Fatalf("%d tables after compaction, want 1", len(db.tables))
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(a) after compaction = %v, want ErrNotFound (resurrected!)", err)
	}
	remaining, err := collect(db.tables[0].Iter())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range remaining {
		if string(entry.Key) == "a" {
			t.Fatalf("compacted table still holds %+v; tombstone and old value should be gone", entry)
		}
	}
}

func TestCompactionAllDeleted(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, compactionOptions())
	for round := range 2 {
		key := []byte(fmt.Sprintf("k%d", round))
		db.Put(key, []byte("x"))
		db.forceFlush(t)
		db.Delete(key)
		db.forceFlush(t)
	}
	if len(db.tables) != 1 {
		t.Fatalf("%d tables, want 1 after compaction", len(db.tables))
	}
	db.Close()
	db = openTestDB(t, directory, compactionOptions())
	defer db.Close()
	if pairs, _ := db.Scan([]byte("a"), nil); len(pairs) != 0 {
		t.Fatalf("Scan after all-deleted compaction = %v, want empty", pairs)
	}
}

func TestCompactionSurvivesReopen(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, compactionOptions())
	for number := range 2000 {
		key := fmt.Sprintf("key%05d", number)
		db.Put([]byte(key), []byte("value-"+key))
	}
	db.Close()

	db = openTestDB(t, directory, compactionOptions())
	defer db.Close()
	for number := range 2000 {
		key := fmt.Sprintf("key%05d", number)
		mustGet(t, db, key, "value-"+key)
	}
	if files, _ := filepath.Glob(filepath.Join(directory, "*.sst")); len(files) != len(db.tables) {
		t.Fatalf("%d .sst files, %d tables after reopen", len(files), len(db.tables))
	}
}

func TestCompactionBloomFilterStaysUseful(t *testing.T) {
	db := openTestDB(t, t.TempDir(), Options{MemtableBytes: 16 << 10, L0CompactionTrigger: 4, SyncWrites: false})
	defer db.Close()
	for number := range 20000 {
		db.Put([]byte(fmt.Sprintf("key%06d", number)), []byte("v"))
	}
	oldest := db.tables[len(db.tables)-1] // the big compacted table
	falsePositives := 0
	for number := range 2000 {
		if oldest.bloom.MayContain([]byte(fmt.Sprintf("missing%06d", number))) {
			falsePositives++
		}
	}
	if falsePositives > 100 { // 5%; the target is 1%
		t.Fatalf("compacted table bloom: %d/2000 false positives, want <= 100 (filter undersized)", falsePositives)
	}
}
