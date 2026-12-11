package kvraft

import (
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func trimTo(server *Server, shard int, floor uint64) {
	var floors [shardctrl.NumShards]uint64
	floors[shard] = floor
	server.applyCommand(Command{Operation: OperationTrimFeed, FeedFloors: floors})
}

func feedEntries(t *testing.T, server *Server, shard int) int {
	t.Helper()
	start, end := feedRange(shard)
	pairs, err := server.store.Scan(start, end)
	if err != nil {
		t.Fatal(err)
	}
	return len(pairs)
}

func TestTrimNeverPassesTheWatermark(t *testing.T) {
	server := newStandaloneBareServer()
	for range 6 {
		put(server, tagged+"x", "v", 0, 0)
	}
	server.state.Txn[taggedShard()].Watermark = 3
	trimTo(server, taggedShard(), 100)
	if floor := server.state.Txn[taggedShard()].FeedFloor; floor != 3 {
		t.Fatalf("floor = %d, want the watermark 3", floor)
	}
	if entries := feedEntries(t, server, taggedShard()); entries != 3 {
		t.Fatalf("%d feed entries left, want 3 (positions 4..6)", entries)
	}
	if batch := feedOf(t, server, taggedShard(), 3); len(batch.Events) != 3 || batch.Events[0].Ts != 4 {
		t.Fatalf("feed after the floor = %+v", batch)
	}
	trimTo(server, taggedShard(), 2)
	if floor := server.state.Txn[taggedShard()].FeedFloor; floor != 3 {
		t.Fatalf("a lower proposal moved the floor back to %d", floor)
	}
}

func TestTrimIsBoundedPerEntry(t *testing.T) {
	server := newStandaloneBareServer()
	total := feedTrimChunk + 500
	for range total {
		put(server, tagged+"x", "v", 0, 0)
	}
	server.state.Txn[taggedShard()].Watermark = uint64(total)
	trimTo(server, taggedShard(), uint64(total))
	if floor := server.state.Txn[taggedShard()].FeedFloor; floor != feedTrimChunk {
		t.Fatalf("one entry trimmed to %d, want at most %d", floor, feedTrimChunk)
	}
	trimTo(server, taggedShard(), uint64(total))
	if floor := server.state.Txn[taggedShard()].FeedFloor; floor != uint64(total) {
		t.Fatalf("the second entry trimmed to %d, want %d", floor, total)
	}
	if entries := feedEntries(t, server, taggedShard()); entries != 0 {
		t.Fatalf("%d feed entries left", entries)
	}
}

func TestTrimSkipsShardsNotServed(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	shard := shardctrl.NumShards - 1
	put(server, string(keyInShard(shard)), "v", 0, 0)
	server.state.Txn[shard].Watermark = 1
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	trimTo(server, shard, 1)
	if floor := server.state.Txn[shard].FeedFloor; floor != 0 || feedEntries(t, server, shard) != 1 {
		t.Fatalf("a handoff shard was trimmed: floor %d", floor)
	}
}

func TestFeedTrimProposal(t *testing.T) {
	var oldClocks, watermarks, floors [shardctrl.NumShards]uint64
	if _, worthIt := feedTrimProposal(oldClocks, watermarks, floors); worthIt {
		t.Fatal("nothing to trim, but a proposal was worth it")
	}
	oldClocks[3], watermarks[3], floors[3] = 50, 20, 20
	if _, worthIt := feedTrimProposal(oldClocks, watermarks, floors); worthIt {
		t.Fatal("the floor is already at the watermark, but a proposal was worth it")
	}
	watermarks[3] = 40
	if proposal, worthIt := feedTrimProposal(oldClocks, watermarks, floors); !worthIt || proposal[3] != 40 {
		t.Fatalf("proposal %v, %v; want shard 3 trimmed to 40", proposal, worthIt)
	}
}
