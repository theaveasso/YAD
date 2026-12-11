package kvraft

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func TestFeedKeysSortByShardThenTimestamp(t *testing.T) {
	ordered := [][]byte{feedKey(0, 1), feedKey(0, 2), feedKey(0, 256), feedKey(1, 1), feedKey(11, 1)}
	for index := 1; index < len(ordered); index++ {
		if bytes.Compare(ordered[index-1], ordered[index]) >= 0 {
			t.Fatalf("feed key %d does not sort before key %d", index-1, index)
		}
	}
	shard, timestamp, err := parseFeedKey(feedKey(7, 4242))
	if err != nil || shard != 7 || timestamp != 4242 {
		t.Fatalf("parseFeedKey = %d, %d, %v; want 7, 4242", shard, timestamp, err)
	}
	if _, _, err := parseFeedKey(storageKey(7, []byte("k"), 3)); err == nil {
		t.Fatal("a version key parsed as a feed key")
	}
}

func TestFeedRangesStayOutsideEveryShardRange(t *testing.T) {
	_, lastShardEnd := shardRange(shardctrl.NumShards - 1)
	firstFeedStart, _ := feedRange(0)
	if bytes.Compare(lastShardEnd, firstFeedStart) > 0 {
		t.Fatalf("shard ranges end at %x, after the feed starts at %x", lastShardEnd, firstFeedStart)
	}
	for shard := range shardctrl.NumShards {
		start, end := feedRange(shard)
		key := feedKey(shard, 99)
		if bytes.Compare(key, start) < 0 || bytes.Compare(key, end) >= 0 {
			t.Fatalf("feed key of shard %d is outside its feed range", shard)
		}
	}
}

func TestEventRoundTrip(t *testing.T) {
	event := storedEvent{Txn: true, Writes: []TxnWrite{
		{Key: []byte("{a}x"), Value: []byte("hello")},
		{Key: []byte("{a}y"), Delete: true},
		{Key: []byte("{a}z"), Value: []byte{}},
	}}
	decoded, err := decodeEvent(encodeEvent(event.Txn, event.Writes))
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.Txn || len(decoded.Writes) != 3 {
		t.Fatalf("decoded %+v", decoded)
	}
	for index, write := range event.Writes {
		got := decoded.Writes[index]
		if !bytes.Equal(got.Key, write.Key) || !bytes.Equal(got.Value, write.Value) || got.Delete != write.Delete {
			t.Fatalf("write %d: got %+v, want %+v", index, got, write)
		}
	}
	plain, err := decodeEvent(encodeEvent(false, []TxnWrite{{Key: []byte("k"), Value: []byte("v")}}))
	if err != nil || plain.Txn || !reflect.DeepEqual(plain.Writes[0].Value, []byte("v")) {
		t.Fatalf("plain event decoded as %+v, %v", plain, err)
	}
}

func TestBrokenEventsAreErrors(t *testing.T) {
	encoded := encodeEvent(false, []TxnWrite{{Key: []byte("key"), Value: []byte("value")}})
	for _, broken := range [][]byte{nil, {9}, encoded[:len(encoded)-1], append(bytes.Clone(encoded), 0x01)} {
		if _, err := decodeEvent(broken); err == nil {
			t.Fatalf("decodeEvent(%x) accepted a broken event", broken)
		}
	}
}
