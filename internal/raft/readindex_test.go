package raft

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func readIndexWithin(node *Node, limit time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return node.ReadIndex(ctx)
}

func TestReadIndexNeedsAQuorumRound(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leaderID := cluster.checkOneLeader()
	written := cluster.one("x", 3)
	leader := cluster.node(leaderID)
	index, err := readIndexWithin(leader, time.Second)
	if err != nil || index < written {
		t.Fatalf("ReadIndex = %d, %v; want at least %d", index, err, written)
	}

	cluster.network.Disconnect(leaderID)
	if index, err := readIndexWithin(leader, 200*time.Millisecond); err == nil {
		t.Fatalf("a leader cut off from every follower confirmed read index %d", index)
	}
}

func TestReadIndexNotReadyBeforeACurrentTermCommit(t *testing.T) {
	leader := newClockedLeader(t, newManualClock(), DefaultConfig(0, threePeers), 1, 1)
	leader.mu.Lock()
	leader.currentTerm = 2
	leader.becomeLeader()
	leader.mu.Unlock()
	if _, err := readIndexWithin(leader, 100*time.Millisecond); !errors.Is(err, ErrLeaderNotReady) {
		t.Fatalf("ReadIndex = %v, want ErrLeaderNotReady: the commit index may miss writes acknowledged by the previous leader", err)
	}
}

func TestFollowerReadIndexAsksTheLeader(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leaderID := cluster.checkOneLeader()
	written := cluster.one("x", 3)
	followerID := (leaderID + 1) % 3
	follower := cluster.node(followerID)
	index, err := readIndexWithin(follower, time.Second)
	if err != nil || index < written {
		t.Fatalf("follower ReadIndex = %d, %v; want at least %d", index, err, written)
	}

	others := []int{leaderID, (leaderID + 2) % 3}
	cluster.network.Partition([]int{followerID}, others)
	if index, err := readIndexWithin(follower, 200*time.Millisecond); err == nil {
		t.Fatalf("a follower cut off from the leader got read index %d", index)
	}
}

type readIndexHandler struct {
	answeringHandler
}

func (readIndexHandler) HandleReadIndex(args ReadIndexArgs) ReadIndexReply {
	return ReadIndexReply{Term: args.Term, Index: 42, Ok: true}
}

func TestReadIndexOverRPC(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go ServeRPC(listener, readIndexHandler{})
	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reply, err := transport.ReadIndex(ctx, 1, ReadIndexArgs{Term: 3})
	if err != nil || !reply.Ok || reply.Index != 42 {
		t.Fatalf("ReadIndex over RPC = %+v, %v; want index 42", reply, err)
	}
}

type countingPersister struct {
	*MemoryPersister
	saves int
}

func (persister *countingPersister) Save(state []byte, snapshot []byte) error {
	persister.saves++
	return persister.MemoryPersister.Save(state, snapshot)
}

func TestHeartbeatWithNothingNewWritesNothingToDisk(t *testing.T) {
	persister := &countingPersister{MemoryPersister: NewMemoryPersister()}
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	node.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: []LogEntry{{Term: 1}}})
	before := persister.saves
	for range 5 {
		node.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1})
	}
	if persister.saves != before {
		t.Fatalf("5 empty heartbeats caused %d saves (each an fsync on a real disk): a ReadIndex round would cost a disk write per follower", persister.saves-before)
	}
	node.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []LogEntry{{Term: 1}}})
	if persister.saves != before+1 {
		t.Fatal("a new entry was not saved")
	}
}
