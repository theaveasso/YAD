package raft

import (
	"sync"
	"testing"
	"time"
)

type manualClock struct {
	mu      sync.Mutex
	current time.Time
}

func newManualClock() *manualClock {
	return &manualClock{current: time.Unix(1_000_000, 0)}
}

func (clock *manualClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.current
}

func (clock *manualClock) Advance(step time.Duration) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.current = clock.current.Add(step)
}

func newClockedNode(t *testing.T, id int, clock *manualClock, persister *MemoryPersister) *Node {
	t.Helper()
	config := DefaultConfig(id, threePeers)
	config.Clock = clock.Now
	node, err := NewNode(config, nil, persister, nil)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func heartbeatFrom(leaderID, term int) AppendEntriesArgs {
	return AppendEntriesArgs{Term: term, LeaderID: leaderID}
}

func TestNoVoteWithinTheLeaseWindow(t *testing.T) {
	clock := newManualClock()
	node := newClockedNode(t, 0, clock, NewMemoryPersister())
	node.HandleAppendEntries(heartbeatFrom(2, 1))

	clock.Advance(node.config.ElectionTimeoutMin - time.Millisecond)
	if reply := node.HandleRequestVote(requestVote(2, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("granted a real vote moments after hearing from the leader")
	}
	if node.currentTerm != 1 {
		t.Fatalf("term = %d after an ignored vote request, want 1", node.currentTerm)
	}

	clock.Advance(2 * time.Millisecond)
	if reply := node.HandleRequestVote(requestVote(2, 1, 0, 0)); !reply.VoteGranted {
		t.Fatal("refused a vote although the leader went quiet for the whole election timeout")
	}
}

func TestRestartedNodeKeepsTheVotePromise(t *testing.T) {
	clock := newManualClock()
	persister := NewMemoryPersister()
	before := newClockedNode(t, 0, clock, persister)
	before.currentTerm = 3
	before.persist()

	restarted := newClockedNode(t, 0, clock, persister)
	if reply := restarted.HandleRequestVote(requestVote(4, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("a restarted node voted at once: it may have acked a leader's heartbeat just before it crashed")
	}
	if reply := restarted.HandleRequestVote(preVote(4, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("a restarted node granted a pre-vote at once")
	}
	clock.Advance(restarted.config.ElectionTimeoutMin)
	if reply := restarted.HandleRequestVote(requestVote(4, 1, 0, 0)); !reply.VoteGranted {
		t.Fatal("a restarted node still refused to vote after a whole election timeout")
	}
}

func TestFreshNodeVotesAtOnce(t *testing.T) {
	node := newClockedNode(t, 0, newManualClock(), NewMemoryPersister())
	if reply := node.HandleRequestVote(requestVote(1, 1, 0, 0)); !reply.VoteGranted {
		t.Fatal("a node with no persisted state refused its first vote")
	}
}
