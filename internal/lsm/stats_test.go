package lsm

import (
	"fmt"
	"testing"
)

func TestStatsCountFlushesAndCompactions(t *testing.T) {
	db, err := Open(t.TempDir(), Options{MemtableBytes: 1 << 10, L0CompactionTrigger: 2, SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for number := range 300 {
		if err := db.Put([]byte(fmt.Sprintf("key%04d", number)), []byte("a value of some length")); err != nil {
			t.Fatal(err)
		}
	}
	stats := db.Stats()
	if stats.Flushes == 0 || stats.Compactions == 0 {
		t.Fatalf("after 300 puts into a 1 KB memtable, stats = %+v; want flushes and compactions counted", stats)
	}
	if stats.Tables == 0 || stats.TableBytes == 0 {
		t.Fatalf("stats = %+v; want the tables on disk and their size", stats)
	}
}
