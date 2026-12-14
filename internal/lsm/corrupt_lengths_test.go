package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

const allocationBudget = 64 << 20

func bytesAllocatedBy(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestWALHeaderClaimingAHugeBodyIsATornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	written := writeTestWAL(t, path, 3)
	header := make([]byte, walHeaderSize)
	header[4] = byte(KindPut)
	binary.LittleEndian.PutUint32(header[5:9], 1<<30)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	file.Write(append(header, "a few bytes"...))
	file.Close()

	var replayed []Entry
	allocated := bytesAllocatedBy(func() { replayed = replayAll(t, path) })
	assertSameEntries(t, replayed, written)
	if allocated > allocationBudget {
		t.Fatalf("replay allocated %d MiB for a header that claims a 1 GiB body in a file of a few bytes", allocated>>20)
	}
}

func TestSSTableFooterClaimingAHugeIndexIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	if _, err := WriteSSTable(path, newSliceIterator(testEntries(10)...), 10); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	footer := contents[len(contents)-sstableFooterSize:]
	binary.LittleEndian.PutUint64(footer[8:16], 1<<40)
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		t.Fatal(err)
	}

	var openErr error
	allocated := bytesAllocatedBy(func() {
		var table *SSTable
		if table, openErr = OpenSSTable(path); openErr == nil {
			table.Close()
		}
	})
	if openErr == nil {
		t.Fatal("a footer whose index runs past the end of the file opened without an error")
	}
	if allocated > allocationBudget {
		t.Fatalf("opening allocated %d MiB for an index length the file cannot hold", allocated>>20)
	}
}

func TestDataEntryClaimingAHugeKeyIsAnError(t *testing.T) {
	encoded := []byte{byte(KindPut)}
	encoded = binary.AppendUvarint(encoded, 1<<40)
	encoded = binary.AppendUvarint(encoded, 0)
	encoded = append(encoded, "key"...)
	var decodeErr error
	allocated := bytesAllocatedBy(func() {
		_, decodeErr = decodeDataEntry(bufio.NewReader(bytes.NewReader(encoded)), int64(len(encoded)))
	})
	if decodeErr == nil {
		t.Fatal("an entry whose key is longer than the data section decoded without an error")
	}
	if allocated > allocationBudget {
		t.Fatalf("decoding allocated %d MiB", allocated>>20)
	}
}
