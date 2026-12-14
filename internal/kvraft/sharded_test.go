package kvraft

import (
	"context"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func writeShardedKeys(t *testing.T, store *kvclient.RemoteStore, count int) map[string]string {
	t.Helper()
	written := map[string]string{}
	for index := range count {
		key, value := fmt.Sprintf("key-%d", index), fmt.Sprintf("value-%d", index)
		if err := store.Put([]byte(key), []byte(value)); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
		written[key] = value
	}
	return written
}

func expectShardedKeys(t *testing.T, store *kvclient.RemoteStore, written map[string]string) {
	t.Helper()
	for key, want := range written {
		got, err := store.Get([]byte(key))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", key, got, err, want)
		}
	}
}

func shardsOf(config shardctrl.Config, gid int) []int {
	var shards []int
	for shard, owner := range config.Shards {
		if owner == gid {
			shards = append(shards, shard)
		}
	}
	return shards
}

func waitForNoKeys(t *testing.T, group *shardedGroup, shards []int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		left := 0
		for _, shard := range shards {
			left += group.keysInShard(shard)
		}
		if left == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("group %d still holds keys of shards %v it gave away", group.gid, shards)
}

func TestShardsMoveWhenGroupJoins(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{MaxRaftStateBytes: 8000})
	first := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	store := kvclient.NewRemoteStore(first.addresses)
	defer store.Close()
	written := writeShardedKeys(t, store, 60)

	second := cluster.addGroup(2)
	config := cluster.waitSettled(10 * time.Second)
	if len(shardsOf(config, 1)) != 6 || len(shardsOf(config, 2)) != 6 {
		t.Fatalf("config %d: %v, want 6 shards per group", config.Num, config.Shards)
	}
	throughSecond := kvclient.NewRemoteStore(second.addresses)
	defer throughSecond.Close()
	expectShardedKeys(t, throughSecond, written)
	waitForNoKeys(t, first, shardsOf(config, 2))
	for _, server := range second.liveServers() {
		if installed := server.shardsInstalled.Load(); installed != 6 {
			t.Errorf("a group 2 replica installed %d shards, want 6", installed)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cluster.controller.Leave(ctx, []int{1}); err != nil {
		t.Fatal(err)
	}
	config = cluster.waitSettled(10 * time.Second)
	if len(shardsOf(config, 2)) != shardctrl.NumShards {
		t.Fatalf("after group 1 left: %v", config.Shards)
	}
	expectShardedKeys(t, store, written)
	waitForNoKeys(t, first, shardsOf(config, 2))
}

func TestForwardedRequestToTheWrongGroupGets409(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	first := cluster.addGroup(1)
	cluster.addGroup(2)
	config := cluster.waitSettled(10 * time.Second)
	key := keyInShard(shardsOf(config, 2)[0])
	leader := first.leader()
	status, _, header := send(t, "GET", "http://"+first.addresses[leader]+"/kv/"+string(key), "", map[string]string{wire.ForwardedHeader: "1"})
	if status != http.StatusConflict || header.Get(wire.ConfigHeader) != strconv.Itoa(config.Num) {
		t.Fatalf("forwarded GET of a group 2 key on group 1's leader: %d, config header %q; want 409 and %d", status, header.Get(wire.ConfigHeader), config.Num)
	}
}

func runShardedWorkload(t *testing.T, cluster *shardedCluster, addresses []string, duration time.Duration, reconfigure func(ctx context.Context)) ([]linearizability.Operation, []string) {
	t.Helper()
	recorder := linearizability.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	var events []string
	var running sync.WaitGroup
	running.Add(2)
	go func() {
		defer running.Done()
		cluster.nemesis(ctx, &events)
	}()
	go func() {
		defer running.Done()
		reconfigure(ctx)
	}()
	for clientNumber := range 4 {
		store := kvclient.NewRemoteStore(addresses)
		store.ReadMode = readModes[clientNumber%len(readModes)]
		running.Add(1)
		go func() {
			defer running.Done()
			defer store.Close()
			linearizability.RunKVWorkload(ctx, clientNumber, store, linearizability.KVWorkload{Keys: 6, Pause: time.Millisecond}, recorder)
		}()
	}
	running.Wait()
	return recorder.History(), events
}

func TestShardedLinearizableUnderMigration(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{MaxRaftStateBytes: 4000, VersionRetention: time.Second, VacuumEvery: 250 * time.Millisecond})
	cluster.unreliable = true
	first := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	step := nemesisDuration() / 6
	var changes []string
	history, events := runShardedWorkload(t, cluster, first.addresses, nemesisDuration(), func(ctx context.Context) {
		pause := func() bool {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(step):
				return true
			}
		}
		if !pause() {
			return
		}
		third := cluster.addGroup(2)
		changes = append(changes, "join 2")
		if !pause() {
			return
		}
		cluster.addGroup(3)
		changes = append(changes, "join 3")
		if !pause() || cluster.controller.Leave(ctx, []int{1}) != nil {
			return
		}
		changes = append(changes, "leave 1")
		if !pause() || cluster.controller.Join(ctx, 1, first.addresses) != nil {
			return
		}
		changes = append(changes, "join 1 again")
		if !pause() || cluster.controller.Move(ctx, 0, third.gid) != nil {
			return
		}
		changes = append(changes, "move shard 0 to group 2")
	})
	config := cluster.waitSettled(40 * time.Second)
	result := linearizability.Check(linearizability.KVModel, history, 20*time.Second)
	t.Logf("%d operations, changes %v, %d nemesis events, final config %d %v, result %v", len(history), changes, len(events), config.Num, config.Shards, result)
	if len(changes) < 3 {
		t.Errorf("only %d config changes happened during the workload", len(changes))
	}
	if len(history) < 30 {
		t.Errorf("only %d operations finished", len(history))
	}
	if result != linearizability.Ok {
		t.Fatalf("history is %v; saved to %s", result, saveHistory(t, history, append(changes, events...)))
	}
}

func TestMigrationDuringLeaderChanges(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{MaxRaftStateBytes: 2000})
	first := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	store := kvclient.NewRemoteStore(first.addresses)
	defer store.Close()
	written := writeShardedKeys(t, store, 80)

	second := cluster.addGroup(2)
	kills, killsMidMove := 0, 0
	for round := range 8 {
		group := []*shardedGroup{first, second}[round%2]
		if leader := group.leader(); leader >= 0 {
			if _, settled := cluster.settledAt(); !settled {
				killsMidMove++
			}
			cluster.crash(group, leader)
			time.Sleep(300 * time.Millisecond)
			cluster.restart(group, leader)
			kills++
		}
		time.Sleep(100 * time.Millisecond)
	}
	config := cluster.waitSettled(20 * time.Second)
	t.Logf("%d leader kills, %d before the groups had settled; settled at config %d", kills, killsMidMove, config.Num)
	if kills < 4 || killsMidMove < 1 {
		t.Fatalf("%d leaders killed, %d during the move; want at least 4 and 1", kills, killsMidMove)
	}
	expectShardedKeys(t, store, written)
	waitForNoKeys(t, first, shardsOf(config, 2))
}

func sendAs(t *testing.T, method, address, key, value string, clientID, sequence int) (int, string) {
	t.Helper()
	status, body, _ := send(t, method, "http://"+address+"/kv/"+key, value, map[string]string{
		wire.ClientIDHeader: strconv.Itoa(clientID),
		wire.SequenceHeader: strconv.Itoa(sequence),
	})
	return status, strings.TrimSpace(body)
}

func retriedWriteAcrossAMove(t *testing.T, options ServerOptions) linearizability.Result {
	cluster := newShardedCluster(t, options)
	first := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	address := first.addresses[0]
	key := string(keyInShard(shardctrl.NumShards - 1))
	recorder := linearizability.NewRecorder()
	record := func(client int, operation, value string, found bool, call int64) {
		recorder.Add(linearizability.Operation{
			ClientID: client,
			Input:    linearizability.KVInput{Operation: operation, Key: key, Value: value},
			Output:   linearizability.KVOutput{Value: value, Found: found},
			Call:     call,
			Return:   recorder.Now(),
		})
	}

	retriedCall := recorder.Now()
	if status, body := sendAs(t, "PUT", address, key, "1", 7, 1); status != http.StatusNoContent {
		t.Fatalf("first put: %d %s", status, body)
	}
	call := recorder.Now()
	status, body := sendAs(t, "GET", address, key, "", 8, 1)
	record(8, "get", body, status == http.StatusOK, call)
	call = recorder.Now()
	sendAs(t, "PUT", address, key, "2", 9, 1)
	record(9, "put", "2", true, call)
	call = recorder.Now()
	status, body = sendAs(t, "GET", address, key, "", 8, 2)
	record(8, "get", body, status == http.StatusOK, call)

	cluster.addGroup(2)
	cluster.waitSettled(10 * time.Second)
	if status, body := sendAs(t, "PUT", address, key, "1", 7, 1); status != http.StatusNoContent {
		t.Fatalf("retried put: %d %s", status, body)
	}
	record(7, "put", "1", true, retriedCall)
	call = recorder.Now()
	status, body = sendAs(t, "GET", address, key, "", 8, 3)
	record(8, "get", body, status == http.StatusOK, call)
	return linearizability.Check(linearizability.KVModel, recorder.History(), 5*time.Second)
}

func TestRetriedWriteAcrossAMoveIsAppliedOnce(t *testing.T) {
	if result := retriedWriteAcrossAMove(t, ServerOptions{}); result != linearizability.Ok {
		t.Fatalf("a write retried after its shard moved: %v, want ok", result)
	}
}

func TestCheckerCatchesDuplicateTableNotMoved(t *testing.T) {
	if result := retriedWriteAcrossAMove(t, ServerOptions{dropMovedDuplicates: true}); result != linearizability.Illegal {
		t.Fatalf("with the duplicate table dropped on install: %v, want illegal", result)
	}
}
