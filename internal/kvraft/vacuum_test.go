package kvraft

import (
	"errors"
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
