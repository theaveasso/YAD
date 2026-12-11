package kvraft

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func advanceWatermark(server *Server, shard int, watermark uint64) {
	command := Command{Operation: OperationAdvanceWatermark}
	command.Watermarks[shard] = watermark
	server.applyCommand(command)
}

func TestVacuumKeepsWhatSnapshotsCanSee(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"kept", "1", 0, 0)
	put(server, tagged+"kept", "2", 0, 0)
	put(server, tagged+"deleted", "3", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "deleted")})
	put(server, tagged+"kept", "5", 0, 0)
	put(server, tagged+"revived", "6", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "revived")})
	put(server, tagged+"revived", "8", 0, 0)

	before := map[uint64]map[string]string{}
	for snapshot := uint64(4); snapshot <= 8; snapshot++ {
		before[snapshot] = map[string]string{}
		for _, key := range []string{"kept", "deleted", "revived"} {
			value, err := readAt(server, key, snapshot)
			if errors.Is(err, kv.ErrNotFound) {
				value = "<none>"
			}
			before[snapshot][key] = value
		}
	}

	advanceWatermark(server, taggedShard(), 4)

	if server.state.Txn[taggedShard()].Watermark != 4 {
		t.Fatalf("watermark = %d, want 4", server.state.Txn[taggedShard()].Watermark)
	}
	for snapshot, values := range before {
		for key, want := range values {
			value, err := readAt(server, key, snapshot)
			if errors.Is(err, kv.ErrNotFound) {
				value = "<none>"
			}
			if value != want {
				t.Fatalf("%s at %d = %q after vacuum, want %q", key, snapshot, value, want)
			}
		}
	}
	if versions := storedVersions(t, server, tagged+"kept"); len(versions) != 2 {
		t.Fatalf("kept has versions %v, want [5 2]", versions)
	}
	if versions := storedVersions(t, server, tagged+"deleted"); len(versions) != 0 {
		t.Fatalf("deleted has versions %v, want none (a tombstone below the watermark goes too)", versions)
	}
	if versions := storedVersions(t, server, tagged+"revived"); len(versions) != 3 {
		t.Fatalf("revived has versions %v, want all 3 (all above the watermark)", versions)
	}
	if _, err := readAt(server, "kept", 3); !errors.Is(err, ErrSnapshotTooOld) {
		t.Fatalf("read at 3 after the watermark moved to 4: %v", err)
	}

	advanceWatermark(server, taggedShard(), 2)
	if server.state.Txn[taggedShard()].Watermark != 4 {
		t.Fatal("the watermark went backwards")
	}
}

func TestVacuumSkipsShardsNotServed(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	shard := shardctrl.NumShards - 1
	key := string(keyInShard(shard))
	put(server, key, "1", 0, 0)
	put(server, key, "2", 0, 0)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	advanceWatermark(server, shard, 2)
	if versions := storedVersions(t, server, key); len(versions) != 2 || server.state.Txn[shard].Watermark != 0 {
		t.Fatalf("handoff shard vacuumed: versions %v, watermark %d", versions, server.state.Txn[shard].Watermark)
	}
}

type readCountingStore struct {
	kv.Store
	pairsRead int
	fullScans int
}

func (store *readCountingStore) Scan(start, end []byte) ([]kv.KV, error) {
	store.fullScans++
	pairs, err := store.Store.Scan(start, end)
	store.pairsRead += len(pairs)
	return pairs, err
}

func (store *readCountingStore) ScanLimit(start, end []byte, limit int) ([]kv.KV, error) {
	pairs, err := store.Store.(limitScanner).ScanLimit(start, end, limit)
	store.pairsRead += len(pairs)
	return pairs, err
}

func (store *readCountingStore) First(start, end []byte) (kv.KV, bool, error) {
	return store.Store.(firstFinder).First(start, end)
}

func TestVacuumReadsABoundedChunkPerLogEntry(t *testing.T) {
	server := newStandaloneBareServer()
	counting := &readCountingStore{Store: server.store}
	server.store = counting
	keys := 3 * vacuumChunk
	for round := range 2 {
		for number := range keys {
			put(server, fmt.Sprintf("%skey%05d", tagged, number), strconv.Itoa(round), 0, 0)
		}
	}
	shard := taggedShard()
	watermark := server.state.Txn[shard].Clock
	entries := 0
	for {
		counting.pairsRead, counting.fullScans = 0, 0
		advanceWatermark(server, shard, watermark)
		entries++
		if counting.fullScans != 0 || counting.pairsRead > vacuumChunk {
			t.Fatalf("entry %d read %d pairs and made %d full scans; want at most %d pairs and no full scan", entries, counting.pairsRead, counting.fullScans, vacuumChunk)
		}
		if server.state.Txn[shard].VacuumFrom == nil {
			break
		}
		if entries > 20 {
			t.Fatal("the vacuum never reached the end of the shard")
		}
	}
	if entries < 3 {
		t.Fatalf("%d entries vacuumed %d versions; want the work split into chunks", entries, 2*keys)
	}
	for number := range keys {
		key := fmt.Sprintf("%skey%05d", tagged, number)
		if versions := storedVersions(t, server, key); len(versions) != 1 {
			t.Fatalf("%s keeps versions %v, want only the newest", key, versions)
		}
		if value, err := newestStored(server.store, key); err != nil || string(value) != "1" {
			t.Fatalf("%s = %q, %v after vacuum", key, value, err)
		}
	}
}
