package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeTableBytes(t *testing.T, entries []Entry) (string, []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "000001.sst")
	if _, err := WriteSSTable(path, newSliceIterator(entries...), len(entries)); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, contents
}

func flipByteAt(t *testing.T, path string, contents []byte, position int) {
	t.Helper()
	corrupted := bytes.Clone(contents)
	corrupted[position] ^= 0x01
	if err := os.WriteFile(path, corrupted, 0o644); err != nil {
		t.Fatal(err)
	}
}

func footerOffsets(contents []byte) (indexOffset, bloomOffset int) {
	tail := contents[len(contents)-sstableFooterSize:]
	return int(binary.LittleEndian.Uint64(tail[0:8])), int(binary.LittleEndian.Uint64(tail[16:24]))
}

func TestFlippedValueByteIsAnErrorNotData(t *testing.T) {
	path, contents := writeTableBytes(t, testEntries(100))
	valueAt := bytes.Index(contents, []byte("value-key0050"))
	if valueAt < 0 {
		t.Fatal("the value of key0050 is not in the table bytes")
	}
	flipByteAt(t, path, contents, valueAt+8)

	table, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable: %v (only a value changed; the index and filter are intact)", err)
	}
	defer table.Close()
	entry, found, err := table.Get([]byte("key0050"))
	if !errors.Is(err, ErrCorruptTable) {
		t.Fatalf("Get(key0050) over a flipped value byte = %q, found %v, err %v; want ErrCorruptTable", entry.Value, found, err)
	}
	if _, err := collect(table.Iter()); !errors.Is(err, ErrCorruptTable) {
		t.Fatalf("iterating over a flipped value byte: err %v, want ErrCorruptTable", err)
	}
}

func TestFlippedIndexByteRefusesToOpen(t *testing.T) {
	path, contents := writeTableBytes(t, testEntries(100))
	indexOffset, _ := footerOffsets(contents)
	flipByteAt(t, path, contents, indexOffset+2)
	if _, err := OpenSSTable(path); !errors.Is(err, ErrCorruptTable) {
		t.Fatalf("OpenSSTable with a flipped index byte = %v, want ErrCorruptTable: a wrong index key sends Get to the wrong block and answers not-found", err)
	}
}

func TestFlippedBloomByteRefusesToOpen(t *testing.T) {
	path, contents := writeTableBytes(t, testEntries(100))
	_, bloomOffset := footerOffsets(contents)
	flipByteAt(t, path, contents, bloomOffset+10)
	if _, err := OpenSSTable(path); !errors.Is(err, ErrCorruptTable) {
		t.Fatalf("OpenSSTable with a flipped bloom byte = %v, want ErrCorruptTable: a cleared bit makes Get skip a key that is there", err)
	}
}

const goldenV2Path = "testdata/v2.sst"

func TestSSTableGoldenV2(t *testing.T) {
	table, err := OpenSSTable(goldenV2Path)
	if err != nil {
		t.Fatalf("OpenSSTable(%s): %v", goldenV2Path, err)
	}
	defer table.Close()
	got, err := collect(table.Iter())
	if err != nil {
		t.Fatal(err)
	}
	assertSameEntries(t, got, goldenEntries)
}

func TestDatabaseWithAVersion1TableReadsAndCompactsToVersion2(t *testing.T) {
	directory := t.TempDir()
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "000001.sst"), golden, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, manifestFileName), []byte("000001.sst\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db := openTestDB(t, directory, Options{MemtableBytes: 64, L0CompactionTrigger: 2, SyncWrites: false})
	defer db.Close()
	mustGet(t, db, "apple", "red")
	for number := range 20 {
		if err := db.Put([]byte(fmt.Sprintf("new%02d", number)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if len(db.tables) != 1 || db.tables[0].version != sstableVersion {
		t.Fatalf("after compaction: %d tables, first at version %d; want one table at version %d", len(db.tables), db.tables[0].version, sstableVersion)
	}
	mustGet(t, db, "apple", "red")
	mustGet(t, db, "cherry", "dark red")
	mustGet(t, db, "new19", "value")
}
