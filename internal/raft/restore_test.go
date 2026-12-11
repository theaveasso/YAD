package raft

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type recordingTransport struct {
	voteRequests atomic.Int32
}

func (transport *recordingTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	transport.voteRequests.Add(1)
	return RequestVoteReply{}, errUnreachable
}

func (transport *recordingTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, errUnreachable
}

func (transport *recordingTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return InstallSnapshotReply{}, errUnreachable
}

func seededNode(t *testing.T, transport Transport) (*Node, *MemoryPersister) {
	t.Helper()
	persister := NewMemoryPersister()
	if err := SeedFromSnapshot(persister, 5, 2, []byte("state-up-to-5")); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	return mustNode(NewNode(DefaultConfig(0, threePeers), transport, persister, make(chan ApplyMsg, 10))), persister
}

func TestSnapshotReportsTerm(t *testing.T) {
	node := leaderWithCommitted(NewMemoryPersister(), 5)
	if term, taken := node.Snapshot(3, []byte("a")); !taken || term != 1 {
		t.Fatalf("Snapshot(3) = term %d, taken %v; want 1, true", term, taken)
	}
	if _, taken := node.Snapshot(2, []byte("older")); taken {
		t.Fatal("Snapshot(2) after Snapshot(3) reported taken")
	}
}

func TestSeedFromSnapshot(t *testing.T) {
	node, _ := seededNode(t, nil)
	if node.snapshotIndex != 5 || node.snapshotTerm != 2 || node.lastIndex() != 5 {
		t.Fatalf("snapshotIndex=%d snapshotTerm=%d lastIndex=%d, want 5, 2, 5", node.snapshotIndex, node.snapshotTerm, node.lastIndex())
	}
	if node.commitIndex != 5 || node.lastApplied != 5 || node.currentTerm != 2 || node.votedFor != -1 {
		t.Fatalf("commitIndex=%d lastApplied=%d term=%d votedFor=%d, want 5, 5, 2, -1", node.commitIndex, node.lastApplied, node.currentTerm, node.votedFor)
	}
	if node.pendingSnapshot == nil || !bytes.Equal(node.pendingSnapshot.Snapshot, []byte("state-up-to-5")) || node.pendingSnapshot.SnapshotIndex != 5 {
		t.Fatal("the seeded snapshot is not queued for the state machine")
	}
	if !node.waitingForLeader {
		t.Fatal("a seeded node must wait for a leader")
	}
}

func TestSeedRefusesExistingState(t *testing.T) {
	persister := NewMemoryPersister()
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	node.HandleRequestVote(requestVote(3, 1, 0, 0))
	if err := SeedFromSnapshot(persister, 5, 2, []byte("x")); err == nil {
		t.Fatal("SeedFromSnapshot overwrote existing Raft state")
	}
}

func TestRestoredNodeRefusesVotes(t *testing.T) {
	node, _ := seededNode(t, nil)
	preVote := requestVote(3, 1, 10, 2)
	preVote.PreVote = true
	if reply := node.HandleRequestVote(preVote); reply.VoteGranted {
		t.Fatal("a restored node granted a pre-vote before catching up")
	}
	if reply := node.HandleRequestVote(requestVote(3, 1, 10, 2)); reply.VoteGranted {
		t.Fatal("a restored node granted a vote before catching up")
	}
}

func TestRestoredNodeDoesNotCampaign(t *testing.T) {
	transport := &recordingTransport{}
	node, _ := seededNode(t, transport)
	node.electionDeadline = time.Now().Add(-time.Second)
	node.tick()
	time.Sleep(50 * time.Millisecond)
	if count := transport.voteRequests.Load(); count != 0 {
		t.Fatalf("a restored node sent %d vote requests before catching up", count)
	}
}

func TestRestoredNodeWaitsUntilCaughtUp(t *testing.T) {
	node, persister := seededNode(t, nil)

	insideSnapshot := appendRequest(3, 2, 2, []int{2, 2}, 9)
	if reply := node.HandleAppendEntries(insideSnapshot); !reply.Success || !node.waitingForLeader {
		t.Fatalf("entries inside the snapshot: success=%v waiting=%v, want true, true", reply.Success, node.waitingForLeader)
	}

	partial := appendRequest(3, 5, 2, []int{3, 3}, 9)
	if reply := node.HandleAppendEntries(partial); !reply.Success || !node.waitingForLeader {
		t.Fatalf("log up to 7 of commit 9: success=%v waiting=%v, want true, true", reply.Success, node.waitingForLeader)
	}
	if restarted := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister.Copy(), nil)); !restarted.waitingForLeader {
		t.Fatal("a crash during catch-up cleared the wait")
	}

	rest := appendRequest(3, 7, 3, []int{3, 3}, 9)
	if reply := node.HandleAppendEntries(rest); !reply.Success || node.waitingForLeader {
		t.Fatalf("log up to 9 of commit 9: success=%v waiting=%v, want true, false", reply.Success, node.waitingForLeader)
	}
	if node.votedFor != 1 {
		t.Fatalf("votedFor = %d after catching up, want the leader (1)", node.votedFor)
	}
	if reply := node.HandleRequestVote(requestVote(3, 2, 20, 3)); reply.VoteGranted {
		t.Fatal("voted for another candidate in the term it caught up in")
	}
	restarted := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister.Copy(), nil))
	if restarted.waitingForLeader || restarted.votedFor != 1 {
		t.Fatalf("after restart waiting=%v votedFor=%d, want false, 1", restarted.waitingForLeader, restarted.votedFor)
	}
	node.lastLeaderContact = time.Time{}
	if reply := node.HandleRequestVote(requestVote(4, 2, 20, 3)); !reply.VoteGranted {
		t.Fatal("a caught-up node refused a valid vote in a later term once the leader went quiet")
	}
}

func waitForSnapshotAt(t *testing.T, node *Node, index int) (term int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		node.mu.Lock()
		snapshotIndex, snapshotTerm := node.snapshotIndex, node.snapshotTerm
		node.mu.Unlock()
		if snapshotIndex == index {
			return snapshotTerm
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("node did not snapshot at index %d", index)
	return 0
}

func TestRestoredNodeDoesNotElectWithoutCommittedEntry(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	wiped, lagging := (leader+1)%3, (leader+2)%3
	for number := 1; number <= snapshotEvery; number++ {
		cluster.one(fmt.Sprintf("before-%d", number), 3)
	}
	snapshotTerm := waitForSnapshotAt(t, cluster.node(wiped), snapshotEvery)
	oldSnapshot, err := cluster.persisters[wiped].ReadSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	cluster.network.Disconnect(lagging)
	committedIndex := cluster.one("x", 2)

	cluster.crash(wiped)
	restored := NewMemoryPersister()
	if err := SeedFromSnapshot(restored, snapshotEvery, snapshotTerm, oldSnapshot); err != nil {
		t.Fatal(err)
	}
	cluster.persisters[wiped] = restored
	cluster.startNode(wiped)
	delete(cluster.crashed, wiped)

	cluster.network.Disconnect(leader)
	cluster.network.Connect(wiped)
	cluster.network.Connect(lagging)
	time.Sleep(1500 * time.Millisecond)
	cluster.checkNoLeader([]int{wiped, lagging})

	cluster.network.Connect(leader)
	cluster.one("after", 3)
	if count, command := cluster.committedCount(committedIndex); count != 3 || command != "x" {
		t.Fatalf("index %d: %d nodes applied %q, want 3 nodes with x", committedIndex, count, command)
	}
}

func (transport *recordingTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	return ReadIndexReply{}, errUnreachable
}

func TestSeedForFullRestoreVotesAtOnce(t *testing.T) {
	persister := NewMemoryPersister()
	if err := SeedForFullRestore(persister, 5, 2, []byte("state-up-to-5")); err != nil {
		t.Fatal(err)
	}
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if node.waitingForLeader || node.snapshotIndex != 5 || node.commitIndex != 5 || node.currentTerm != 2 {
		t.Fatalf("waiting=%v snapshotIndex=%d commitIndex=%d term=%d, want false, 5, 5, 2", node.waitingForLeader, node.snapshotIndex, node.commitIndex, node.currentTerm)
	}
	node.lastLeaderContact = time.Time{}
	if reply := node.HandleRequestVote(requestVote(3, 1, 5, 2)); !reply.VoteGranted {
		t.Fatal("a node seeded for a full restore refused a vote for an equally up-to-date candidate")
	}
	if err := SeedForFullRestore(persister, 5, 2, []byte("x")); err == nil {
		t.Fatal("SeedForFullRestore overwrote existing Raft state")
	}
}
