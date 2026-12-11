package kvraft

import (
	"testing"

	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func movedTxnState() shardTxnState {
	return shardTxnState{Clock: 42, Watermark: 30, Outcomes: map[uint64]CommitOutcome{7: {Sequence: 3, Committed: true, CommitTs: 41}}}
}

func TestInstallShardCarriesClockWatermarkAndOutcomes(t *testing.T) {
	server := newBareServer(2)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	shard := shardctrl.NumShards - 1
	moved := movedTxnState()
	server.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, TxnState: moved, LastSequence: map[uint64]uint64{7: 3}})
	installed := server.state.Txn[shard]
	if installed.Clock != 42 || installed.Watermark != 30 || installed.Outcomes[7] != moved.Outcomes[7] {
		t.Fatalf("installed txn state %+v, want %+v", installed, moved)
	}
	moved.Outcomes[7] = CommitOutcome{}
	if server.state.Txn[shard].Outcomes[7].CommitTs != 41 {
		t.Fatal("installed outcomes share memory with the command")
	}
	key := keyInShard(shard)
	put(server, string(key), "after the move", 0, 0)
	if server.state.Txn[shard].Clock != 43 {
		t.Fatalf("first write after the move at clock %d, want 43", server.state.Txn[shard].Clock)
	}
}

func TestDeleteShardResetsTxnState(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	shard := shardctrl.NumShards - 1
	put(server, string(keyInShard(shard)), "v", 0, 0)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	server.applyCommand(Command{Operation: OperationDeleteShard, ConfigNum: 2, Shard: shard})
	if txnState := server.state.Txn[shard]; txnState.Clock != 0 || txnState.Watermark != 0 || txnState.Outcomes != nil {
		t.Fatalf("txn state after delete = %+v, want empty", txnState)
	}
}

func TestSnapshotKeepsVersionsAndTxnState(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "old", 0, 0)
	snapshot := begin(t, server)
	put(server, tagged+"x", "new", 0, 0)
	commit(t, server, txnSpec{snapshot: snapshot, writes: map[string]string{"y": "1"}, clientID: 9, sequence: 1})
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	restored := newStandaloneBareServer()
	restored.store = memstore.New()
	if restored.state, err = restoreSnapshot(restored.store, data); err != nil {
		t.Fatal(err)
	}
	if value, err := readAt(restored, "x", snapshot); err != nil || value != "old" {
		t.Fatalf("x at the old snapshot after restore = %q, %v", value, err)
	}
	if restored.state.Txn[taggedShard()].Clock != 3 || restored.state.Txn[taggedShard()].Outcomes[9].CommitTs != 3 {
		t.Fatalf("restored txn state %+v", restored.state.Txn[taggedShard()])
	}
}
