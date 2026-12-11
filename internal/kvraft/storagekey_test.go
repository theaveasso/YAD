package kvraft

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

func TestStorageKeyRoundTrip(t *testing.T) {
	cases := [][]byte{[]byte("a"), {0x00}, {0x00, 0xFF, 0x00}, {0xFF}, []byte("key\x00with\x01zero"), bytes.Repeat([]byte{0}, 5)}
	for _, userKey := range cases {
		for _, timestamp := range []uint64{0, 1, 1 << 40} {
			encoded := storageKey(7, userKey, timestamp)
			shard, decodedKey, decodedTimestamp, err := parseStorageKey(encoded)
			if err != nil || shard != 7 || !bytes.Equal(decodedKey, userKey) || decodedTimestamp != timestamp {
				t.Fatalf("%q@%d: got shard %d key %q ts %d err %v", userKey, timestamp, shard, decodedKey, decodedTimestamp, err)
			}
		}
	}
}

func randomKey() []byte {
	key := make([]byte, rand.IntN(4))
	for index := range key {
		key[index] = []byte{0x00, 0x01, 0x7F, 0xFF}[rand.IntN(4)]
	}
	return key
}

func TestStorageKeyKeepsOrder(t *testing.T) {
	for range 5000 {
		first, second := randomKey(), randomKey()
		want := bytes.Compare(first, second)
		got := bytes.Compare(storageKey(3, first, 0), storageKey(3, second, 0))
		if want != got {
			t.Fatalf("user keys %x vs %x compare %d, storage keys compare %d", first, second, want, got)
		}
	}
}

func TestNewerTimestampSortsFirst(t *testing.T) {
	older, newer := storageKey(1, []byte("k"), 5), storageKey(1, []byte("k"), 9)
	if bytes.Compare(newer, older) >= 0 {
		t.Fatal("the newer version must sort before the older one")
	}
}

func TestShardRangeHoldsOnlyItsShard(t *testing.T) {
	start, end := shardRange(4)
	for shard := range 12 {
		key := storageKey(shard, []byte{0xFF, 0xFF}, 0)
		inside := bytes.Compare(key, start) >= 0 && bytes.Compare(key, end) < 0
		if inside != (shard == 4) {
			t.Fatalf("shard %d key inside shard 4 range: %v", shard, inside)
		}
	}
}

func TestParseStorageKeyRejectsGarbage(t *testing.T) {
	for _, garbage := range [][]byte{nil, {0x00}, {0x00, 0x01, 'a'}, {0x00, 0x01, 'a', 0x00, 0x02, 1, 2, 3, 4, 5, 6, 7, 8}} {
		if _, _, _, err := parseStorageKey(garbage); err == nil {
			t.Fatalf("parseStorageKey(%x) accepted garbage", garbage)
		}
	}
}
