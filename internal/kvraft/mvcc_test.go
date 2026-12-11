package kvraft

import (
	"bytes"
	"errors"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func newStandaloneBareServer() *Server {
	server := newBareServer(1)
	server.state = newStandaloneState()
	server.state.Protocol = raft.ProtocolLevel
	return server
}

func newestStored(store kv.Store, key string) ([]byte, error) {
	value, _, found, err := (&Server{store: store}).visibleVersion(shardctrl.ShardOf([]byte(key)), []byte(key), ^uint64(0))
	if err == nil && !found {
		err = kv.ErrNotFound
	}
	return value, err
}

func storedVersions(t *testing.T, server *Server, key string) []uint64 {
	t.Helper()
	shard := shardctrl.ShardOf([]byte(key))
	pairs, err := server.store.Scan(storageKey(shard, []byte(key), ^uint64(0)), keyVersionsEnd(shard, []byte(key)))
	if err != nil {
		t.Fatal(err)
	}
	var timestamps []uint64
	for _, pair := range pairs {
		_, _, timestamp, err := parseStorageKey(pair.Key)
		if err != nil {
			t.Fatal(err)
		}
		timestamps = append(timestamps, timestamp)
	}
	return timestamps
}

func TestVersionEncodingRoundTrip(t *testing.T) {
	for _, testCase := range []struct {
		value     []byte
		tombstone bool
	}{{[]byte("hello"), false}, {[]byte{}, false}, {nil, true}} {
		value, tombstone, err := decodeVersion(encodeVersion(testCase.value, testCase.tombstone))
		if err != nil || tombstone != testCase.tombstone || !bytes.Equal(value, testCase.value) {
			t.Fatalf("round trip of %q/%v = %q/%v", testCase.value, testCase.tombstone, value, tombstone)
		}
	}
}

func TestPutsCreateVersionsNewestFirst(t *testing.T) {
	server := newStandaloneBareServer()
	for _, value := range []string{"one", "two", "three"} {
		if result := put(server, "k", value, 0, 0); result.err != nil {
			t.Fatal(result.err)
		}
	}
	if got := storedVersions(t, server, "k"); len(got) != 3 || got[0] != 3 || got[1] != 2 || got[2] != 1 {
		t.Fatalf("versions of k = %v, want [3 2 1]", got)
	}
	result := server.applyCommand(Command{Operation: OperationGet, Key: []byte("k")})
	if result.err != nil || string(result.value) != "three" {
		t.Fatalf("Get = %q, %v; want three", result.value, result.err)
	}
	if clock := server.state.Txn[shardctrl.ShardOf([]byte("k"))].Clock; clock != 3 {
		t.Fatalf("shard clock = %d, want 3", clock)
	}
}

func TestDeleteWritesATombstone(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, "k", "one", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte("k")})
	if result := server.applyCommand(Command{Operation: OperationGet, Key: []byte("k")}); !errors.Is(result.err, kv.ErrNotFound) {
		t.Fatalf("Get after delete = %q, %v; want not found", result.value, result.err)
	}
	if got := storedVersions(t, server, "k"); len(got) != 2 {
		t.Fatalf("versions after put+delete = %v, want 2 (value and tombstone)", got)
	}
	value, commitTs, found, err := server.visibleVersion(shardctrl.ShardOf([]byte("k")), []byte("k"), 1)
	if err != nil || !found || commitTs != 1 || string(value) != "one" {
		t.Fatalf("visible at 1 = %q ts %d found %v err %v; want one at 1", value, commitTs, found, err)
	}
}

func TestKeyVersionsEndExcludesLongerKeys(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, "{t}k", "short", 0, 0)
	put(server, "{t}k\x00\x01", "longer", 0, 0)
	put(server, "{t}k\x01", "other", 0, 0)
	if got := storedVersions(t, server, "{t}k"); len(got) != 1 {
		t.Fatalf("versions of k = %v, want only its own", got)
	}
}
