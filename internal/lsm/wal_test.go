package lsm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// writeTestWAL appends count records: even numbers are puts, odd are deletes.
// Keys and values are fixed width, so every record has the same size.
func writeTestWAL(t *testing.T, path string, count int) []Entry {
	t.Helper()
	wal, err := OpenWAL(path, false)
	if err != nil {
		t.Fatal(err)
	}
	var written []Entry
	for number := range count {
		entry := Entry{Key: []byte(fmt.Sprintf("key%03d", number)), Kind: KindPut,
			Value: []byte(fmt.Sprintf("value%03d", number))}
		if number%2 == 1 {
			entry.Kind, entry.Value = KindDelete, []byte{}
		}
		if err := wal.Append(entry); err != nil {
			t.Fatal(err)
		}
		written = append(written, entry)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	return written
}

func replayAll(t *testing.T, path string) []Entry {
	t.Helper()
	var replayed []Entry
	err := ReplayWAL(path, func(entry Entry) error {
		replayed = append(replayed, entry)
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayWAL = %v, want nil", err)
	}
	return replayed
}

func assertSameEntries(t *testing.T, got, want []Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("replayed %d entries, want %d", len(got), len(want))
	}
	for index := range want {
		if string(got[index].Key) != string(want[index].Key) ||
			string(got[index].Value) != string(want[index].Value) ||
			got[index].Kind != want[index].Kind {
			t.Fatalf("entry %d = %+v, want %+v", index, got[index], want[index])
		}
	}
}

func TestWALRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	written := writeTestWAL(t, path, 100)
	assertSameEntries(t, replayAll(t, path), written)
}

func TestWALMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "does-not-exist.log")
	if replayed := replayAll(t, path); len(replayed) != 0 {
		t.Fatalf("replayed %d entries from a missing file", len(replayed))
	}
}

func TestWALTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	written := writeTestWAL(t, path, 10)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash mid-write: chop the last 5 bytes off record 10.
	if err := os.Truncate(path, info.Size()-5); err != nil {
		t.Fatal(err)
	}
	assertSameEntries(t, replayAll(t, path), written[:9])
}

func TestWALTornHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	written := writeTestWAL(t, path, 10)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after only 3 bytes of the 11th record's header.
	if _, err := file.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	file.Close()
	assertSameEntries(t, replayAll(t, path), written)
}

func TestWALCorruptChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	written := writeTestWAL(t, path, 10)
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Record 10 (index 9) is a delete with key "key009" — the last byte
	// of the file is the last byte of that key. Flip it.
	contents[len(contents)-1] ^= 0xFF
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		t.Fatal(err)
	}
	assertSameEntries(t, replayAll(t, path), written[:9])
}

// halfWriteFile writes only half of the first Write and returns an error
// (like a full disk), then behaves normally.
type halfWriteFile struct {
	*os.File
	failedOnce bool
}

func (file *halfWriteFile) Write(data []byte) (int, error) {
	if !file.failedOnce {
		file.failedOnce = true
		written, _ := file.File.Write(data[:len(data)/2])
		return written, errors.New("no space left on device")
	}
	return file.File.Write(data)
}

// Review finding: after a partial write, later "successful" appends sit
// behind a torn record and are silently lost on replay. Once an append
// fails, every later append must fail too.
func TestWALFailedAppendPoisonsLaterAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	wal, err := OpenWAL(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Append(putEntry("before", "1")); err != nil {
		t.Fatal(err)
	}
	wal.logFile = &halfWriteFile{File: wal.logFile.(*os.File)}
	if err := wal.Append(putEntry("torn", "2")); err == nil {
		t.Fatal("Append with a half write returned nil")
	}
	if err := wal.Append(putEntry("after", "3")); err == nil {
		t.Fatal("Append after a failed Append succeeded; it would be lost behind the torn record on replay")
	}
	wal.Close()
	assertSameEntries(t, replayAll(t, path), []Entry{putEntry("before", "1")})
}
