package kvraft

import (
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func feedOf(t *testing.T, server *Server, shard int, after uint64) ChangeBatch {
	t.Helper()
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	batch, err := server.changesAfter(shard, after, 100)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func TestFeedMovesWithTheShard(t *testing.T) {
	shard := shardctrl.NumShards - 1
	key := string(keyInShard(shard))
	oldOwner := newBareServer(1)
	newOwner := newBareServer(2)
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	}
	put(oldOwner, key, "one", 0, 0)
	put(oldOwner, key, "two", 0, 0)
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	}
	payload, err := oldOwner.shardForTransfer(2, shard)
	if err != nil {
		t.Fatal(err)
	}
	newOwner.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, Pairs: payload.Pairs, LastSequence: payload.LastSequence, TxnState: payload.TxnState})
	newOwner.applyCommand(Command{Operation: OperationShardConfirmed, ConfigNum: 2, Shard: shard})
	put(newOwner, key, "three", 0, 0)
	batch := feedOf(t, newOwner, shard, 0)
	if len(batch.Events) != 3 {
		t.Fatalf("feed at the new owner = %+v, want the 2 moved events and the new one", batch)
	}
	for index, want := range []string{"one", "two", "three"} {
		if event := batch.Events[index]; event.Ts != uint64(index+1) || event.Writes[0].Value != want {
			t.Fatalf("event %d = %+v, want ts %d value %q", index, event, index+1, want)
		}
	}

	oldOwner.applyCommand(Command{Operation: OperationDeleteShard, ConfigNum: 2, Shard: shard})
	start, end := feedRange(shard)
	if pairs, _ := oldOwner.store.Scan(start, end); len(pairs) != 0 {
		t.Fatalf("the old owner kept %d feed entries after delete-shard", len(pairs))
	}
}

func TestDroppedMovedFeedLeavesAHole(t *testing.T) {
	shard := shardctrl.NumShards - 1
	oldOwner := newBareServer(1)
	newOwner := newBareServer(2)
	newOwner.options.dropMovedFeed = true
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	}
	put(oldOwner, string(keyInShard(shard)), "one", 0, 0)
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	}
	payload, err := oldOwner.shardForTransfer(2, shard)
	if err != nil {
		t.Fatal(err)
	}
	newOwner.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, Pairs: payload.Pairs, TxnState: payload.TxnState})
	newOwner.stateMu.RLock()
	_, err = newOwner.changesAfter(shard, 0, 100)
	newOwner.stateMu.RUnlock()
	if err != errFeedHole {
		t.Fatalf("reading a feed installed without its events = %v, want errFeedHole", err)
	}
}
