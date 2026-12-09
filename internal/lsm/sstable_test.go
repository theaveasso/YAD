package lsm

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata golden files")

// testEntries returns count sorted entries; every 7th is a tombstone.
func testEntries(count int) []Entry {
	entries := make([]Entry, count)
	for number := range count {
		key := fmt.Sprintf("key%04d", number)
		if number%7 == 3 {
			entries[number] = deleteEntry(key)
		} else {
			entries[number] = putEntry(key, "value-"+key)
		}
	}
	return entries
}

func writeTestTable(t *testing.T, entries []Entry) *SSTable {
	t.Helper()
	path := filepath.Join(t.TempDir(), "000001.sst")
	written, err := WriteSSTable(path, newSliceIterator(entries...), len(entries))
	if err != nil {
		t.Fatalf("WriteSSTable: %v", err)
	}
	if written != len(entries) {
		t.Fatalf("WriteSSTable wrote %d entries, want %d", written, len(entries))
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf(".tmp file left behind after a successful write")
	}
	table, err := OpenSSTable(path)
	if err != nil {
		t.Fatalf("OpenSSTable: %v", err)
	}
	t.Cleanup(func() { table.Close() })
	return table
}

func TestSSTableIter(t *testing.T) {
	entries := testEntries(1000)
	table := writeTestTable(t, entries)
	got, err := collect(table.Iter())
	if err != nil {
		t.Fatal(err)
	}
	assertSameEntries(t, got, entries)
}

func TestSSTableGet(t *testing.T) {
	entries := testEntries(1000)
	table := writeTestTable(t, entries)

	for _, want := range entries {
		got, ok, err := table.Get(want.Key)
		if err != nil || !ok {
			t.Fatalf("Get(%q) = ok %v, err %v; want found", want.Key, ok, err)
		}
		if got.Kind != want.Kind || string(got.Value) != string(want.Value) {
			t.Fatalf("Get(%q) = %+v, want %+v", want.Key, got, want)
		}
	}

	// before the first key, between two keys, after the last key
	for _, missingKey := range []string{"a", "key0500x", "zzz"} {
		if _, ok, err := table.Get([]byte(missingKey)); ok || err != nil {
			t.Fatalf("Get(%q) = ok %v, err %v; want not found, nil", missingKey, ok, err)
		}
	}
}

func TestSSTableEmpty(t *testing.T) {
	table := writeTestTable(t, nil)
	if _, ok, err := table.Get([]byte("anything")); ok || err != nil {
		t.Fatalf("Get on empty table = ok %v, err %v", ok, err)
	}
	if got, _ := collect(table.Iter()); len(got) != 0 {
		t.Fatalf("Iter on empty table yielded %d entries", len(got))
	}
}

func TestSSTableRejectsUnsortedInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.sst")
	_, err := WriteSSTable(path, newSliceIterator(putEntry("b", "1"), putEntry("a", "2")), 2)
	if err == nil {
		t.Fatal("WriteSSTable accepted keys out of order")
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("a failed write left a table behind")
	}
}

func TestSSTableBadMagic(t *testing.T) {
	directory := t.TempDir()
	for name, contents := range map[string][]byte{
		"short.sst": []byte("tiny"),
		"zeros.sst": make([]byte, 100),
	} {
		path := filepath.Join(directory, name)
		os.WriteFile(path, contents, 0o644)
		if _, err := OpenSSTable(path); !errors.Is(err, ErrBadMagic) {
			t.Errorf("OpenSSTable(%s) = %v, want ErrBadMagic", name, err)
		}
	}
}

func TestSSTableFutureVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "future.sst")
	if _, err := WriteSSTable(path, newSliceIterator(testEntries(10)...), 10); err != nil {
		t.Fatal(err)
	}
	contents, _ := os.ReadFile(path)
	versionAt := len(contents) - sstableFooterSize + 32
	binary.LittleEndian.PutUint16(contents[versionAt:], 2)
	os.WriteFile(path, contents, 0o644)
	if _, err := OpenSSTable(path); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("OpenSSTable(version 2) = %v, want ErrUnsupportedVersion", err)
	}
}

// The golden file pins format v1 forever: if a code change can no longer
// read it, that change broke compatibility with every v1 table on disk.
var goldenEntries = []Entry{
	putEntry("apple", "red"),
	deleteEntry("banana"),
	putEntry("cherry", "dark red"),
}

const goldenPath = "testdata/v1.sst"

func TestGenerateGolden(t *testing.T) {
	if !*updateGolden {
		t.Skip("run with -update to rewrite " + goldenPath)
	}
	os.MkdirAll("testdata", 0o755)
	if _, err := WriteSSTable(goldenPath, newSliceIterator(goldenEntries...), len(goldenEntries)); err != nil {
		t.Fatal(err)
	}
}

func TestSSTableGoldenV1(t *testing.T) {
	table, err := OpenSSTable(goldenPath)
	if err != nil {
		t.Fatalf("OpenSSTable(%s): %v", goldenPath, err)
	}
	defer table.Close()
	got, err := collect(table.Iter())
	if err != nil {
		t.Fatal(err)
	}
	assertSameEntries(t, got, goldenEntries)
}
