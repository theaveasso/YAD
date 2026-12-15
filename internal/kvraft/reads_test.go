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

func readOnLeader(cluster *testCluster, mode, key string) (string, error) {
	for attempt := 0; ; attempt++ {
		value, err := readWith(cluster.servers[cluster.leader()], mode, key)
		if !errors.Is(err, ErrNotLeader) || attempt == 3 {
			return value, err
		}
	}
}

func TestEveryReadPathSeesTheLastWrite(t *testing.T) {
	cluster := newTestCluster(t)
	clerk := NewClerk(cluster.currentServers)
	for round := range 20 {
		want := fmt.Sprintf("v%d", round)
		if err := clerk.Put([]byte("k"), []byte(want)); err != nil {
			t.Fatal(err)
		}
		for _, mode := range []string{ReadLog, ReadIndexed, ReadLease} {
			if value, err := readOnLeader(cluster, mode, "k"); err != nil || value != want {
				t.Fatalf("round %d: %s read on the leader = %q, %v; want %q", round, mode, value, err, want)
			}
		}
		for id, server := range cluster.currentServers() {
			if value, err := readWith(server, ReadFollower, "k"); err != nil || value != want {
				t.Fatalf("round %d: follower read on server %d = %q, %v; want %q (a read right after a write must see it)", round, id, value, err, want)
			}
		}
		leaderID := cluster.leader()
		if value, err := readWith(cluster.servers[(leaderID+1)%3], ReadLease, "k"); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("round %d: lease read on a follower = %q, %v; want ErrNotLeader", round, value, err)
		}
	}
	served := map[string]int64{}
	for _, server := range cluster.currentServers() {
		for _, path := range []string{pathLog, pathReadIndex, pathLease, pathFollower} {
			served[path] += server.reads.count(OperationGet, path)
		}
	}
	for _, path := range []string{pathLog, pathReadIndex, pathLease, pathFollower} {
		if served[path] == 0 {
			t.Errorf("no %s reads were counted: %v", path, served)
		}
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

type entryGate struct {
	raft.Transport
	open <-chan struct{}
}

func (gate entryGate) AppendEntries(ctx context.Context, peerID int, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	if len(args.Entries) > 0 {
		select {
		case <-gate.open:
		case <-ctx.Done():
			return raft.AppendEntriesReply{}, ctx.Err()
		}
	}
	return gate.Transport.AppendEntries(ctx, peerID, args)
}

func TestFirstReadAfterElectionGoesThroughTheLog(t *testing.T) {
	open := make(chan struct{})
	slowElections := func(config *raft.Config) {
		config.ElectionTimeoutMin = 2 * time.Second
		config.ElectionTimeoutMax = 3 * time.Second
	}
	cluster := newTestClusterWrapped(t, slowElections, func(transport raft.Transport) raft.Transport {
		return entryGate{Transport: transport, open: open}
	})
	leader := cluster.servers[cluster.leader()]
	time.AfterFunc(200*time.Millisecond, func() { close(open) })
	if _, err := readWith(leader, ReadIndexed, "k"); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("first read: %v", err)
	}
	if logReads := leader.reads.count(OperationGet, pathLog); logReads != 1 {
		t.Fatalf("log reads %d after the first read, want 1: the leader's term had nothing committed, so ReadIndex was not safe yet", logReads)
	}
	if _, err := readWith(leader, ReadIndexed, "k"); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("second read: %v", err)
	}
	if leader.reads.count(OperationGet, pathReadIndex) == 0 {
		t.Fatal("no read used ReadIndex after the term had a committed entry")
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
	if served := follower.reads.count(OperationSnapshotGet, pathFollower); served == 0 {
		t.Fatal("the follower counted no snapshot reads of its own")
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

func TestReadWithoutAModeUsesReadIndex(t *testing.T) {
	cluster := newTestCluster(t)
	clerk := NewClerk(cluster.currentServers)
	if err := clerk.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	leader := cluster.servers[cluster.leader()]
	waitForLease(t, leader)
	if value, err := readWith(leader, "", "k"); err != nil || value != "v" {
		t.Fatalf("read without a mode = %q, %v", value, err)
	}
	if lease, index := leader.reads.count(OperationGet, pathLease), leader.reads.count(OperationGet, pathReadIndex); lease != 0 || index != 1 {
		t.Fatalf("lease reads %d, readindex reads %d; want 0 and 1: a lease must be asked for, never the default", lease, index)
	}
}

func TestServerDefaultReadModeIsConfigurable(t *testing.T) {
	cluster := newTestClusterWith(t, 3, ServerOptions{DefaultRead: ReadLog})
	clerk := NewClerk(cluster.currentServers)
	if err := clerk.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	leader := cluster.servers[cluster.leader()]
	before := leader.reads.count(OperationGet, pathLog)
	if value, err := readWith(leader, "", "k"); err != nil || value != "v" {
		t.Fatalf("read without a mode = %q, %v", value, err)
	}
	if leader.reads.count(OperationGet, pathLog) != before+1 {
		t.Fatal("a read without a mode did not use the server's default (log)")
	}
}
