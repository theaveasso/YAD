package lsm

import (
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
)

type countingWALFile struct {
	syncs int
}

func (file *countingWALFile) Write(data []byte) (int, error) { return len(data), nil }
func (file *countingWALFile) Sync() error                    { file.syncs++; return nil }
func (file *countingWALFile) Close() error                   { return nil }

func TestWriteBatchSurvivesReopen(t *testing.T) {
	directory := t.TempDir()
	db := openTestDB(t, directory, testOptions(1<<20))
	if err := db.Put([]byte("old"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	puts := []kv.KV{{Key: []byte("a"), Value: []byte("1")}, {Key: []byte("b"), Value: []byte("2")}}
	if err := db.WriteBatch(puts, [][]byte{[]byte("old")}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	reopened := openTestDB(t, directory, testOptions(1<<20))
	defer reopened.Close()
	mustGet(t, reopened, "a", "1")
	mustGet(t, reopened, "b", "2")
	if _, err := reopened.Get([]byte("old")); err != kv.ErrNotFound {
		t.Fatalf("deleted key in a batch: err %v, want ErrNotFound", err)
	}
}

func TestWALBatchSyncsOnce(t *testing.T) {
	file := &countingWALFile{}
	wal := &WAL{logFile: file, syncEvery: true}
	entries := []Entry{{Key: []byte("a"), Value: []byte("1"), Kind: KindPut}, {Key: []byte("b"), Kind: KindDelete}, {Key: []byte("c"), Value: []byte("3"), Kind: KindPut}}
	if err := wal.AppendBatch(entries); err != nil {
		t.Fatal(err)
	}
	if file.syncs != 1 {
		t.Fatalf("%d syncs for one batch, want 1", file.syncs)
	}
}
