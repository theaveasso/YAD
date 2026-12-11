package kvraft

import (
	"errors"
	"strconv"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func newBareServer(gid int) *Server {
	return &Server{store: memstore.New(), options: ServerOptions{Group: gid}, state: newGroupState()}
}

func splitConfig(num int, firstHalf, secondHalf int) shardctrl.Config {
	config := shardctrl.Config{Num: num, Groups: map[int][]string{}}
	for shard := range shardctrl.NumShards {
		config.Shards[shard] = firstHalf
		if shard >= shardctrl.NumShards/2 {
			config.Shards[shard] = secondHalf
		}
	}
	config.Groups[firstHalf] = []string{"first"}
	config.Groups[secondHalf] = []string{"second"}
	return config
}

func keyInShard(shard int) []byte {
	for index := 0; ; index++ {
		key := []byte("shard-key-" + strconv.Itoa(index))
		if shardctrl.ShardOf(key) == shard {
			return key
		}
	}
}

func put(server *Server, key, value string, clientID, sequence uint64) applyResult {
	return server.applyCommand(Command{Operation: OperationPut, Key: []byte(key), Value: []byte(value), ClientID: clientID, Sequence: sequence})
}

func TestFirstConfigServesEveryShardEmpty(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	for shard, status := range server.state.Status {
		if status != shardServing {
			t.Fatalf("shard %d is %v after the first config, want serving", shard, status)
		}
	}
}

func TestOperationOnAShardNotServedIsNotApplied(t *testing.T) {
	server := newBareServer(2)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 2)})
	key := string(keyInShard(0))
	if result := put(server, key, "v", 9, 1); !errors.Is(result.err, ErrWrongGroup) {
		t.Fatalf("put on shard 0 owned by group 1: %v, want ErrWrongGroup", result.err)
	}
	if pairs, _ := server.store.Scan(nil, nil); len(pairs) != 0 {
		t.Fatalf("store has %d pairs after a rejected put", len(pairs))
	}
	if server.state.LastSequence[0][9] != 0 {
		t.Fatal("a rejected put moved the duplicate table")
	}
	other := string(keyInShard(shardctrl.NumShards - 1))
	if result := put(server, other, "v", 9, 2); result.err != nil {
		t.Fatalf("put on an owned shard: %v", result.err)
	}
}

func TestReconfigureWaitsUntilShardsSettle(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	if server.state.Status[0] != shardServing || server.state.Status[shardctrl.NumShards-1] != shardHandoff {
		t.Fatalf("statuses %v, want first half serving, second half handoff", server.state.Status)
	}
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(3, 1, 1)})
	if server.state.Current.Num != 2 {
		t.Fatalf("config %d applied while a shard was in handoff", server.state.Current.Num)
	}
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 2, 2)})
	if server.state.Current.Shards[0] != 1 {
		t.Fatal("a second config 2 replaced the first")
	}
}

func TestInstallShardOnceWithItsDuplicateTable(t *testing.T) {
	server := newBareServer(2)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	shard := shardctrl.NumShards - 1
	if server.state.Status[shard] != shardPulling {
		t.Fatalf("shard %d is %v, want pulling", shard, server.state.Status[shard])
	}
	key := keyInShard(shard)
	pairs := []kv.KV{{Key: storageKey(shard, key, 1), Value: encodeVersion([]byte("moved"), false)}}
	server.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 1, Shard: shard, Pairs: pairs})
	if server.state.Status[shard] != shardPulling {
		t.Fatal("an install for an old config was applied")
	}
	server.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, Pairs: pairs, LastSequence: map[uint64]uint64{9: 4}, TxnState: shardTxnState{Clock: 1}})
	if server.state.Status[shard] != shardConfirming {
		t.Fatalf("shard is %v after install, want confirming", server.state.Status[shard])
	}
	later := []kv.KV{{Key: storageKey(shard, key, 2), Value: encodeVersion([]byte("second install"), false)}}
	server.applyCommand(Command{Operation: OperationInstallShard, ConfigNum: 2, Shard: shard, Pairs: later, TxnState: shardTxnState{Clock: 2}})
	if result := server.applyCommand(Command{Operation: OperationGet, Key: key}); string(result.value) != "moved" {
		t.Fatalf("value %q, want the first install's", result.value)
	}
	put(server, string(key), "retried", 9, 4)
	if result := server.applyCommand(Command{Operation: OperationGet, Key: key}); string(result.value) != "moved" {
		t.Fatal("a retried write the old owner already applied was applied again")
	}
	server.applyCommand(Command{Operation: OperationShardConfirmed, ConfigNum: 2, Shard: shard})
	if server.state.Status[shard] != shardServing {
		t.Fatalf("shard is %v after confirmation, want serving", server.state.Status[shard])
	}
}

func TestDeleteShardOnlyFromHandoff(t *testing.T) {
	server := newBareServer(1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	shard := shardctrl.NumShards - 1
	key := keyInShard(shard)
	put(server, string(key), "old", 9, 1)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})

	payload, err := server.shardForTransfer(1, shard)
	if !errors.Is(err, errShardGone) {
		t.Fatalf("transfer for config 1: %v, want errShardGone", err)
	}
	if _, err := server.shardForTransfer(3, shard); !errors.Is(err, errConfigNotReached) {
		t.Fatalf("transfer for config 3: %v, want errConfigNotReached", err)
	}
	payload, err = server.shardForTransfer(2, shard)
	if err != nil || len(payload.Pairs) != 1 || payload.LastSequence[9] != 1 || payload.TxnState.Clock != 1 {
		t.Fatalf("transfer = %+v, %v", payload, err)
	}

	if result := server.applyCommand(Command{Operation: OperationDeleteShard, ConfigNum: 3, Shard: shard}); !errors.Is(result.err, errConfigNotReached) {
		t.Fatalf("delete for a future config: %v", result.err)
	}
	if result := server.applyCommand(Command{Operation: OperationDeleteShard, ConfigNum: 2, Shard: shard}); result.err != nil {
		t.Fatal(result.err)
	}
	if left, _ := server.store.Scan(nil, nil); len(left) != 0 || server.state.Status[shard] != shardAbsent {
		t.Fatalf("after delete: %d pairs, status %v", len(left), server.state.Status[shard])
	}
	if result := server.applyCommand(Command{Operation: OperationDeleteShard, ConfigNum: 2, Shard: shard}); result.err != nil {
		t.Fatalf("a repeated delete must report success: %v", result.err)
	}
	if _, err := server.shardForTransfer(2, shard); !errors.Is(err, errShardGone) {
		t.Fatalf("transfer after delete: %v, want errShardGone", err)
	}
}

func TestSnapshotKeepsAMigrationInProgress(t *testing.T) {
	server := newBareServer(2)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 2, 2)})
	put(server, string(keyInShard(0)), "v", 5, 3)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 1, 2)})
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restoreSnapshot(memstore.New(), data)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Current.Num != 2 || restored.Previous.Num != 1 || restored.Status != server.state.Status || restored.LastSequence[0][5] != 3 {
		t.Fatalf("restored %+v, want %+v", restored, server.state)
	}
}
