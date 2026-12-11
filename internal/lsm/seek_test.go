package lsm

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
)

func seekTestDB(t *testing.T) *DB {
	t.Helper()
	db := openTestDB(t, t.TempDir(), testOptions(1<<20))
	t.Cleanup(func() { db.Close() })
	for number := 0; number < 100; number += 2 {
		db.Put(fmt.Appendf(nil, "key-%03d", number), []byte("old"))
	}
	db.forceFlush(t)
	for number := 1; number < 100; number += 2 {
		db.Put(fmt.Appendf(nil, "key-%03d", number), []byte("odd"))
	}
	db.forceFlush(t)
	db.Put([]byte("key-050"), []byte("newest"))
	db.Delete([]byte("key-051"))
	return db
}

func TestFirstFindsSmallestLiveKeyInRange(t *testing.T) {
	db := seekTestDB(t)
	cases := []struct {
		start, end string
		wantKey    string
		wantValue  string
		wantFound  bool
	}{
		{"key-050", "key-060", "key-050", "newest", true},
		{"key-051", "key-060", "key-052", "old", true},
		{"key-0505", "key-060", "key-052", "old", true},
		{"key-051", "key-052", "", "", false},
		{"key-099", "", "key-099", "odd", true},
		{"key-100", "", "", "", false},
		{"", "key-001", "key-000", "old", true},
	}
	for _, testCase := range cases {
		var end []byte
		if testCase.end != "" {
			end = []byte(testCase.end)
		}
		pair, found, err := db.First([]byte(testCase.start), end)
		if err != nil || found != testCase.wantFound || string(pair.Key) != testCase.wantKey || string(pair.Value) != testCase.wantValue {
			t.Fatalf("First(%q, %q) = %q=%q, %v, %v; want %q=%q, %v", testCase.start, testCase.end, pair.Key, pair.Value, found, err, testCase.wantKey, testCase.wantValue, testCase.wantFound)
		}
	}
}

func TestScanFromTheMiddle(t *testing.T) {
	db := seekTestDB(t)
	all, err := db.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var want []kv.KV
	for _, pair := range all {
		if bytes.Compare(pair.Key, []byte("key-037")) >= 0 && bytes.Compare(pair.Key, []byte("key-061")) < 0 {
			want = append(want, pair)
		}
	}
	got, err := db.Scan([]byte("key-037"), []byte("key-061"))
	if err != nil || len(got) != len(want) {
		t.Fatalf("Scan from the middle: %d pairs, %v; want %d", len(got), err, len(want))
	}
	for index := range want {
		if !bytes.Equal(got[index].Key, want[index].Key) || !bytes.Equal(got[index].Value, want[index].Value) {
			t.Fatalf("pair %d = %q=%q, want %q=%q", index, got[index].Key, got[index].Value, want[index].Key, want[index].Value)
		}
	}
}

func TestSkiplistSeek(t *testing.T) {
	list := NewSkiplist(1)
	for _, key := range []string{"b", "d", "f"} {
		list.Set(Entry{Key: []byte(key), Kind: KindPut})
	}
	entries, _ := collect(list.Seek([]byte("c")))
	if len(entries) != 2 || string(entries[0].Key) != "d" {
		t.Fatalf("Seek(c) = %v, want d, f", entries)
	}
}
