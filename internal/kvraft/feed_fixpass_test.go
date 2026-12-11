package kvraft

import (
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func TestResyncOutlivesVersionRetention(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{VersionRetention: 300 * time.Millisecond, VacuumEvery: 100 * time.Millisecond})
	store := remoteStoreFor(cluster, 0, 1, 2)
	defer store.Close()
	for index := range 6 {
		if err := store.Put([]byte(tagged+"key-"+strconv.Itoa(index)), []byte("v"+strconv.Itoa(index))); err != nil {
			t.Fatal(err)
		}
	}
	var stop atomic.Bool
	writing := make(chan struct{})
	go func() {
		defer close(writing)
		for !stop.Load() {
			store.Put([]byte(tagged+"clock"), []byte(time.Now().String()))
			time.Sleep(20 * time.Millisecond)
		}
	}()
	store.snapshotPageSize = 1
	store.snapshotPageDelay = 250 * time.Millisecond
	at, pairs, err := store.SnapshotShard(taggedShard())
	stop.Store(true)
	<-writing
	if err != nil {
		t.Fatalf("a resync paging for %v under a 300 ms version retention failed: %v", 7*store.snapshotPageDelay, err)
	}
	found := map[string]string{}
	for _, pair := range pairs {
		found[pair.Key] = pair.Value
	}
	for index := range 6 {
		if key := tagged + "key-" + strconv.Itoa(index); found[key] != "v"+strconv.Itoa(index) {
			t.Fatalf("snapshot at %d lost %s: %v", at, key, found)
		}
	}
	leader := cluster.currentServers()[cluster.leader()]
	deadline := time.Now().Add(5 * time.Second)
	for {
		leader.stateMu.RLock()
		holds, watermark := len(leader.state.Txn[taggedShard()].Holds), leader.state.Txn[taggedShard()].Watermark
		leader.stateMu.RUnlock()
		if holds == 0 && watermark > at {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the resync: %d holds left, watermark %d (snapshot at %d); the hold should be released", holds, watermark, at)
		}
		store.Put([]byte(tagged+"clock"), []byte("after"))
		time.Sleep(50 * time.Millisecond)
	}
}

func TestSnapshotHoldCapsTheWatermarkUntilItExpires(t *testing.T) {
	server := newStandaloneBareServer()
	for range 5 {
		put(server, tagged+"x", "v", 0, 0)
	}
	held := server.applyCommand(Command{Operation: OperationHoldSnapshot, Shard: taggedShard(), Snapshot: 2, ClientID: 7, ProposedAt: 1000})
	if held.err != nil {
		t.Fatal(held.err)
	}
	var watermarks [shardctrl.NumShards]uint64
	watermarks[taggedShard()] = 5
	server.applyCommand(Command{Operation: OperationAdvanceWatermark, Watermarks: watermarks, ProposedAt: 1000 + int64(resyncHoldTTL) - 1})
	if watermark := server.state.Txn[taggedShard()].Watermark; watermark != 2 {
		t.Fatalf("watermark %d with a hold at 2, want 2", watermark)
	}
	server.applyCommand(Command{Operation: OperationAdvanceWatermark, Watermarks: watermarks, ProposedAt: 1000 + int64(resyncHoldTTL) + 1})
	if watermark := server.state.Txn[taggedShard()].Watermark; watermark != 5 {
		t.Fatalf("watermark %d after the hold expired, want 5", watermark)
	}
	if late := server.applyCommand(Command{Operation: OperationHoldSnapshot, Shard: taggedShard(), Snapshot: 3, ClientID: 8, ProposedAt: 2000}); !errors.Is(late.err, ErrSnapshotTooOld) {
		t.Fatalf("a hold below the watermark = %v, want ErrSnapshotTooOld", late.err)
	}
	copied := server.state.Txn[taggedShard()]
	server.applyCommand(Command{Operation: OperationHoldSnapshot, Shard: taggedShard(), Snapshot: 5, ClientID: 9, ProposedAt: 3000})
	moved := server.state.Txn[taggedShard()].clone()
	server.applyCommand(Command{Operation: OperationHoldSnapshot, Shard: taggedShard(), ClientID: 9, Release: true})
	if len(moved.Holds) != 1 || len(server.state.Txn[taggedShard()].Holds) != 0 || copied.Holds[9].At != 0 {
		t.Fatalf("holds: moved copy %v, after release %v", moved.Holds, server.state.Txn[taggedShard()].Holds)
	}
}

func TestMovedFeedStartsAtTheWatermark(t *testing.T) {
	shard := shardctrl.NumShards - 1
	key := string(keyInShard(shard))
	oldOwner, newOwner := newBareServer(1), newBareServer(2)
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	}
	for range 6 {
		put(oldOwner, key, "v", 0, 0)
	}
	oldOwner.state.Txn[shard].Watermark = 4
	for _, server := range []*Server{oldOwner, newOwner} {
		server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	}
	payload, err := oldOwner.shardForTransfer(2, shard)
	if err != nil {
		t.Fatal(err)
	}
	events := 0
	for _, pair := range payload.Pairs {
		if _, timestamp, err := parseFeedKey(pair.Key); err == nil {
			events++
			if timestamp <= 4 {
				t.Fatalf("the payload carries event %d, below the watermark 4", timestamp)
			}
		}
	}
	if events != 2 || payload.TxnState.FeedFloor != 4 {
		t.Fatalf("payload: %d events, floor %d; want 2 events (5, 6) and floor 4", events, payload.TxnState.FeedFloor)
	}
	newOwner.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, Pairs: payload.Pairs, TxnState: payload.TxnState})
	newOwner.applyCommand(Command{Operation: OperationShardConfirmed, ConfigNum: 2, Shard: shard})
	newOwner.stateMu.RLock()
	_, below := newOwner.changesAfter(shard, 2, 100)
	newOwner.stateMu.RUnlock()
	if !errors.Is(below, ErrFeedTrimmed) {
		t.Fatalf("a consumer at 2 after the move = %v, want ErrFeedTrimmed (resync)", below)
	}
	if batch := feedOf(t, newOwner, shard, 4); len(batch.Events) != 2 || batch.Events[0].Ts != 5 {
		t.Fatalf("feed after the cut = %+v", batch)
	}
}

func TestLeaderChangesFasterThanRetentionStillTrimAndVacuum(t *testing.T) {
	cluster := newTestClusterWith(t, 3, ServerOptions{VersionRetention: time.Second, VacuumEvery: 100 * time.Millisecond, ChangeRetention: time.Second})
	shard := taggedShard()
	deadline := time.Now().Add(15 * time.Second)
	changes := 0
	for time.Now().Before(deadline) {
		leader := cluster.leader()
		server := cluster.currentServers()[leader]
		for range 5 {
			server.Put(t.Context(), []byte(tagged+"x"), []byte("v"))
		}
		server.stateMu.RLock()
		watermark, floor := server.state.Txn[shard].Watermark, server.state.Txn[shard].FeedFloor
		server.stateMu.RUnlock()
		if watermark > 0 && floor > 0 {
			t.Logf("watermark %d and feed floor %d after %d leader changes", watermark, floor, changes)
			if changes < 2 {
				t.Fatalf("only %d leader changes happened; the test proves nothing", changes)
			}
			return
		}
		cluster.network.Disconnect(leader)
		time.Sleep(250 * time.Millisecond)
		cluster.network.Connect(leader)
		changes++
	}
	t.Fatalf("with a new leader every ~0.5 s (retention 1 s), after %d changes nothing was ever vacuumed or trimmed", changes)
}
