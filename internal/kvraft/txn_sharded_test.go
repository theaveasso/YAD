package kvraft

import (
	"context"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvclient"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func transactionAcrossAMove(t *testing.T, options ServerOptions) error {
	t.Helper()
	cluster := newShardedCluster(t, options)
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	config := cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	shard := shardctrl.ShardOf([]byte("{move}"))
	newOwner := 1
	if config.Shards[shard] == 1 {
		newOwner = 2
	}
	store := kvclient.NewRemoteStore(append(append([]string{}, first.addresses...), second.addresses...))
	store.RetryFor = 2 * time.Second
	defer store.Close()
	for _, key := range []string{"{move}x", "{move}y"} {
		if err := store.Put([]byte(key), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	conflicting, err := store.Begin([]byte("{move}x"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	disjoint, err := store.Begin([]byte("{move}x"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put([]byte("{move}x"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	clockBeforeMove := conflicting.Snapshot().Snapshot + 1

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cluster.controller.Move(ctx, shard, newOwner); err != nil {
		t.Fatal(err)
	}
	cluster.waitSettledWhere(func(config shardctrl.Config) bool { return config.Shards[shard] == newOwner })

	if value, err := conflicting.Get([]byte("{move}x")); err != nil || string(value) != "old" {
		return fmt.Errorf("snapshot read at the new owner = %q, %v; want old", value, err)
	}
	conflicting.Put([]byte("{move}x"), []byte("from the transaction"))
	if outcome, err := conflicting.Commit(); err != nil || outcome.Committed || outcome.Reason != AbortWriteConflict {
		return fmt.Errorf("commit over a write made before the move = %+v, %v; want %s", outcome, err, AbortWriteConflict)
	}
	disjoint.Put([]byte("{move}y"), []byte("from the transaction"))
	outcome, err := disjoint.Commit()
	if err != nil || !outcome.Committed || outcome.CommitTs <= clockBeforeMove {
		return fmt.Errorf("disjoint commit after the move = %+v, %v; want committed after ts %d", outcome, err, clockBeforeMove)
	}
	if value, err := store.Get([]byte("{move}x")); err != nil || string(value) != "new" {
		return fmt.Errorf("x after the move = %q, %v; want new", value, err)
	}
	return nil
}

func TestTransactionSpansAShardMove(t *testing.T) {
	if err := transactionAcrossAMove(t, ServerOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestMoveTestCatchesTxnStateNotMoved(t *testing.T) {
	if err := transactionAcrossAMove(t, ServerOptions{dropMovedTxnState: true}); err == nil {
		t.Fatal("with the shard's clock dropped on install the move test still passed")
	} else {
		t.Logf("caught, as it should be: %v", err)
	}
}

func (cluster *shardedCluster) waitSettledWhere(wanted func(shardctrl.Config) bool) shardctrl.Config {
	cluster.t.Helper()
	deadline := time.Now().Add(10 * time.Second * slowdown())
	for time.Now().Before(deadline) {
		if latest, settled := cluster.settledAt(); settled && wanted(latest) {
			return latest
		}
		time.Sleep(50 * time.Millisecond)
	}
	cluster.t.Fatalf("the groups did not settle on the wanted config within %v", 10*time.Second*slowdown())
	return shardctrl.Config{}
}

func rangedTransactionAcrossAMove(t *testing.T, options ServerOptions) (CommitOutcome, error) {
	t.Helper()
	cluster := newShardedCluster(t, options)
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	config := cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	shard := shardctrl.ShardOf([]byte("{room}"))
	newOwner := 1
	if config.Shards[shard] == 1 {
		newOwner = 2
	}
	store := kvclient.NewRemoteStore(append(append([]string{}, first.addresses...), second.addresses...))
	store.RetryFor = 2 * time.Second
	defer store.Close()
	txn, err := store.Begin([]byte("{room}x"), IsolationSerializable)
	if err != nil {
		t.Fatal(err)
	}
	if pairs, err := txn.ScanPrefix([]byte("{room}booking/"), 0); err != nil || len(pairs) != 0 {
		t.Fatalf("scan at the old owner = %v, %v; want empty", pairs, err)
	}
	if err := store.Put([]byte("{room}booking/other"), []byte("inserted before the move")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cluster.controller.Move(ctx, shard, newOwner); err != nil {
		t.Fatal(err)
	}
	cluster.waitSettledWhere(func(config shardctrl.Config) bool { return config.Shards[shard] == newOwner })
	txn.Put([]byte("{room}booking/mine"), []byte("from the transaction"))
	return txn.Commit()
}

func TestRangedTransactionSpansAShardMove(t *testing.T) {
	outcome, err := rangedTransactionAcrossAMove(t, ServerOptions{})
	if err != nil || outcome.Committed || outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("commit at the new owner = %+v, %v; want %s", outcome, err, AbortReadRangeConflict)
	}
}

func TestRangedCommitFailsClosedWithoutTheMovedFeed(t *testing.T) {
	outcome, err := rangedTransactionAcrossAMove(t, ServerOptions{dropMovedFeed: true})
	if err == nil && outcome.Committed {
		t.Fatal("with the moved feed dropped, the phantom committed")
	}
	t.Logf("refused, as it should be: %+v, %v", outcome, err)
}
