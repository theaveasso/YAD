package kvraft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

var readModes = []string{ReadLog, ReadIndexed, ReadLease, ReadFollower}

func readWith(server *Server, mode, key string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	value, err := server.Execute(ctx, Command{Operation: OperationGet, Key: []byte(key), Read: mode})
	return string(value), err
}

func TestEveryReadPathSeesTheLastWrite(t *testing.T) {
	cluster := newTestCluster(t)
	clerk := NewClerk(cluster.currentServers)
	leaderID := cluster.leader()
	for round := range 20 {
		want := fmt.Sprintf("v%d", round)
		if err := clerk.Put([]byte("k"), []byte(want)); err != nil {
			t.Fatal(err)
		}
		for _, mode := range readModes {
			for id, server := range cluster.currentServers() {
				value, err := readWith(server, mode, "k")
				onFollower := id != leaderID && mode != ReadFollower
				switch {
				case onFollower && !errors.Is(err, ErrNotLeader):
					t.Fatalf("round %d: %s read on follower %d = %q, %v; want ErrNotLeader", round, mode, id, value, err)
				case !onFollower && (err != nil || value != want):
					t.Fatalf("round %d: %s read on server %d = %q, %v; want %q (a read right after a write must see it)", round, mode, id, value, err, want)
				}
			}
		}
	}
	for _, path := range []string{pathLog, pathReadIndex, pathLease} {
		if served := cluster.servers[leaderID].reads.count(OperationGet, path); served == 0 {
			t.Errorf("the leader counted no %s reads", path)
		}
	}
	follower := cluster.servers[(leaderID+1)%3]
	if served := follower.reads.count(OperationGet, pathFollower); served != 20 {
		t.Errorf("follower counted %d follower reads, want 20", served)
	}
}

func TestLeaseReadFallsBackToReadIndex(t *testing.T) {
	cluster := newTestClusterConfigured(t, 3, ServerOptions{}, func(config *raft.Config) { config.LeaseReads = false })
	clerk := NewClerk(cluster.currentServers)
	if err := clerk.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	leader := cluster.servers[cluster.leader()]
	if value, err := readWith(leader, ReadLease, "k"); err != nil || value != "v" {
		t.Fatalf("lease read with leases off = %q, %v", value, err)
	}
	if leader.reads.count(OperationGet, pathLease) != 0 || leader.reads.count(OperationGet, pathReadIndex) != 1 {
		t.Fatalf("lease reads %d, readindex reads %d; want 0 and 1", leader.reads.count(OperationGet, pathLease), leader.reads.count(OperationGet, pathReadIndex))
	}
}

func TestFirstReadAfterElectionGoesThroughTheLog(t *testing.T) {
	cluster := newTestCluster(t)
	leader := cluster.servers[cluster.leader()]
	if _, err := readWith(leader, ReadIndexed, "k"); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("first read: %v", err)
	}
	if _, err := readWith(leader, ReadIndexed, "k"); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("second read: %v", err)
	}
	if logReads, indexReads := leader.reads.count(OperationGet, pathLog), leader.reads.count(OperationGet, pathReadIndex); logReads != 1 || indexReads != 1 {
		t.Fatalf("log reads %d, readindex reads %d; want 1 and 1: nothing of the new term was committed before the first read", logReads, indexReads)
	}
}

func TestFollowerSnapshotReadWaitsForItsClock(t *testing.T) {
	cluster := newTestCluster(t)
	clerk := NewClerk(cluster.currentServers)
	leaderID := cluster.leader()
	key := []byte("k")
	shard := shardctrl.ShardOf(key)
	follower := cluster.servers[(leaderID+1)%3]
	for round := range 20 {
		want := fmt.Sprintf("v%d", round)
		if err := clerk.Put(key, []byte(want)); err != nil {
			t.Fatal(err)
		}
		leader := cluster.servers[leaderID]
		leader.stateMu.RLock()
		clock := leader.state.Txn[shard].Clock
		leader.stateMu.RUnlock()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		value, err := follower.Execute(ctx, Command{Operation: OperationSnapshotGet, Key: key, Shard: shard, Snapshot: clock, Read: ReadFollower})
		cancel()
		if err != nil || string(value) != want {
			t.Fatalf("round %d: follower snapshot read at %d = %q, %v; want %q", round, clock, value, err, want)
		}
	}
	if served := follower.reads.count(OperationSnapshotGet, pathFollower); served != 20 {
		t.Fatalf("follower counted %d snapshot reads, want 20", served)
	}
}

func TestFollowerSnapshotReadAheadOfItsClockGivesUp(t *testing.T) {
	cluster := newTestCluster(t)
	follower := cluster.servers[(cluster.leader()+1)%3]
	key := []byte("k")
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := follower.Execute(ctx, Command{Operation: OperationSnapshotGet, Key: key, Shard: shardctrl.ShardOf(key), Snapshot: 99, Read: ReadFollower})
	if !errors.Is(err, ErrSnapshotAhead) || time.Since(started) > 2*time.Second {
		t.Fatalf("snapshot read far ahead: %v after %v; want ErrSnapshotAhead within about 1 s", err, time.Since(started))
	}
}

func waitForLease(t *testing.T, server *Server) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if server.node.HoldsLease() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the leader never held a lease")
}
