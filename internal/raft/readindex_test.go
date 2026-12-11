package raft

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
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

type tallyTransport struct {
	mu        sync.Mutex
	appends   map[int]int
	snapshots int
	rejecting int
}

func (transport *tallyTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, errUnreachable
}

func (transport *tallyTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	transport.mu.Lock()
	transport.appends[peerID]++
	transport.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	return AppendEntriesReply{Term: args.Term, Success: peerID != transport.rejecting}, nil
}

func (transport *tallyTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	transport.mu.Lock()
	transport.snapshots++
	transport.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	return InstallSnapshotReply{Term: args.Term}, nil
}

func (transport *tallyTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	return ReadIndexReply{}, errUnreachable
}

func TestConcurrentReadIndexCallsShareRounds(t *testing.T) {
	transport := &tallyTransport{appends: map[int]int{}, rejecting: -1}
	node := leaderWithCommitted(NewMemoryPersister(), 5)
	node.transport = transport
	node.Snapshot(4, []byte("state-up-to-4"))
	node.becomeLeader()
	node.nextIndex[2] = 1

	const callers = 200
	var running sync.WaitGroup
	failures := atomic.Int32{}
	for range callers {
		running.Add(1)
		go func() {
			defer running.Done()
			if _, err := readIndexWithin(node, 2*time.Second); err != nil {
				failures.Add(1)
			}
		}()
	}
	running.Wait()
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if failures.Load() > 0 {
		t.Fatalf("%d of %d ReadIndex calls failed", failures.Load(), callers)
	}
	if transport.snapshots > 0 {
		t.Errorf("read rounds sent %d InstallSnapshots to a lagging follower", transport.snapshots)
	}
	for peerID, sent := range transport.appends {
		if sent > callers/4 {
			t.Errorf("peer %d got %d AppendEntries for %d concurrent reads: rounds are not shared", peerID, sent, callers)
		}
	}
}

func TestRejectedReadHeartbeatsLeaveTheFollowersNextIndexAlone(t *testing.T) {
	transport := &tallyTransport{appends: map[int]int{}, rejecting: 2}
	node := leaderWithCommitted(NewMemoryPersister(), 5)
	node.transport = transport
	node.becomeLeader()
	node.nextIndex[2] = 4

	for range 10 {
		if _, err := readIndexWithin(node, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(time.Second)
	node.mu.Lock()
	for node.ackedRound[2] < node.readRound && time.Now().Before(deadline) {
		node.mu.Unlock()
		time.Sleep(time.Millisecond)
		node.mu.Lock()
	}
	defer node.mu.Unlock()
	if node.ackedRound[2] < node.readRound {
		t.Errorf("a rejecting follower's reply did not count as an ack of the round (acked %d, round %d)", node.ackedRound[2], node.readRound)
	}
	if node.nextIndex[2] != 4 {
		t.Fatalf("10 read rounds moved a rejecting follower's nextIndex from 4 to %d: read rounds must leave catching up to replication", node.nextIndex[2])
	}
}
