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

func newClockedLeader(t *testing.T, clock *manualClock, config Config, logTerms ...int) *Node {
	t.Helper()
	config.Clock = clock.Now
	node, err := NewNode(config, nil, NewMemoryPersister(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, term := range logTerms {
		node.log = append(node.log, LogEntry{Term: term})
	}
	node.currentTerm = logTerms[len(logTerms)-1]
	node.becomeLeader()
	node.commitIndex = node.lastIndex()
	return node
}

func ackHeartbeat(node *Node, peerID int, sent heartbeatSend) {
	node.mu.Lock()
	defer node.mu.Unlock()
	args := AppendEntriesArgs{Term: node.currentTerm, LeaderID: node.config.ID, PrevLogIndex: node.lastIndex()}
	node.handleAppendEntriesReply(peerID, args, AppendEntriesReply{Term: node.currentTerm, Success: true}, sent)
}

func TestLeaseAnchorsAtSendTime(t *testing.T) {
	clock := newManualClock()
	config := DefaultConfig(0, threePeers)
	leader := newClockedLeader(t, clock, config, 1)
	if _, _, held := leader.LeaseRead(); held {
		t.Fatal("a new leader held a lease before any heartbeat was acked")
	}
	sent := heartbeatSend{at: clock.Now()}
	clock.Advance(30 * time.Millisecond)
	ackHeartbeat(leader, 1, sent)

	lease := config.ElectionTimeoutMin - config.MaxClockDrift
	clock.Advance(lease - 30*time.Millisecond - time.Millisecond)
	index, term, held := leader.LeaseRead()
	if !held || index != 2 || term != 1 {
		t.Fatalf("LeaseRead = %d, %d, %v just before the lease ends, want 2, 1, true: the entry and the leader's own empty one", index, term, held)
	}
	clock.Advance(time.Millisecond)
	if _, _, held := leader.LeaseRead(); held {
		t.Fatal("the lease outlived send time + ElectionTimeoutMin - MaxClockDrift: it was anchored at the reply, not the send")
	}
}

func TestNewLeaderHasNoLeaseUntilItCommits(t *testing.T) {
	clock := newManualClock()
	leader := newClockedLeader(t, clock, DefaultConfig(0, threePeers), 1, 1)
	leader.mu.Lock()
	leader.currentTerm = 2
	leader.becomeLeader()
	args := AppendEntriesArgs{Term: leader.currentTerm, LeaderID: leader.config.ID, PrevLogIndex: leader.lastIndex() - 1}
	leader.handleAppendEntriesReply(1, args, AppendEntriesReply{Term: leader.currentTerm, Success: true}, heartbeatSend{at: clock.Now()})
	leader.mu.Unlock()
	if _, _, held := leader.LeaseRead(); held {
		t.Fatal("held a lease with no entry of its own term committed: its commit index may miss acknowledged writes")
	}
	leader.mu.Lock()
	leader.commitIndex = leader.lastIndex()
	leader.mu.Unlock()
	if index, _, held := leader.LeaseRead(); !held || index != 4 {
		t.Fatalf("LeaseRead = %d, %v after committing in its term, want 4, true", index, held)
	}
}

func TestLeaseOffNeverHeld(t *testing.T) {
	clock := newManualClock()
	config := DefaultConfig(0, threePeers)
	config.LeaseReads = false
	leader := newClockedLeader(t, clock, config, 1)
	ackHeartbeat(leader, 1, heartbeatSend{at: clock.Now()})
	if _, _, held := leader.LeaseRead(); held {
		t.Fatal("held a lease with LeaseReads off")
	}
}

func TestDriftAsLongAsTheElectionTimeoutIsRefused(t *testing.T) {
	config := DefaultConfig(0, threePeers)
	config.MaxClockDrift = config.ElectionTimeoutMin
	if _, err := NewNode(config, nil, NewMemoryPersister(), nil); err == nil {
		t.Fatal("accepted a drift bound that leaves no lease at all")
	}
	config.LeaseReads = false
	if _, err := NewNode(config, nil, NewMemoryPersister(), nil); err != nil {
		t.Fatalf("with leases off the drift bound doesn't matter, got %v", err)
	}
}

func waitForLease(t *testing.T, node *Node, want bool, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if node.HoldsLease() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("lease held = %v after %v, want %v", !want, limit, want)
}

func TestLeaseLapsesWithoutAcks(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leaderID := cluster.checkOneLeader()
	cluster.one("x", 3)
	leader := cluster.node(leaderID)
	waitForLease(t, leader, true, time.Second)

	cluster.network.Disconnect(leaderID)
	lease := leader.config.ElectionTimeoutMin - leader.config.MaxClockDrift
	waitForLease(t, leader, false, lease+150*time.Millisecond)
}

func electWhileTheLeaseIsHeld(t *testing.T, skipVotePromise bool) (otherLeaderCommitted bool) {
	t.Helper()
	cluster := newConfiguredTestCluster(t, 3, func(config *Config) {
		config.ElectionTimeoutMin, config.ElectionTimeoutMax = time.Second, 2*time.Second
		config.UnsafeSkipVotePromise = skipVotePromise
	})
	leaderID := cluster.checkOneLeader()
	cluster.one("before", 3)
	leader := cluster.node(leaderID)
	waitForLease(t, leader, true, time.Second)

	challengerID, voterID := (leaderID+1)%3, (leaderID+2)%3
	cluster.network.Partition([]int{leaderID}, []int{challengerID, voterID})
	challenger := cluster.node(challengerID)
	challenger.startElection()
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, isLeader := challenger.State(); isLeader {
			index, _, _ := challenger.Propose([]byte("after"))
			for time.Now().Before(deadline) {
				if commitIndex, _ := challenger.Progress(); commitIndex >= index {
					if !leader.HoldsLease() {
						t.Fatal("the old leader's lease ran out before the check; the test is too slow to show anything")
					}
					return true
				}
				time.Sleep(time.Millisecond)
			}
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func TestLeaseIsUnsafeWithoutTheVotePromise(t *testing.T) {
	if !electWhileTheLeaseIsHeld(t, true) {
		t.Fatal("without the vote promise no other leader committed while the old one held its lease: the negative control shows nothing")
	}
}

func TestVotePromiseKeepsOtherLeadersOutDuringTheLease(t *testing.T) {
	if electWhileTheLeaseIsHeld(t, false) {
		t.Fatal("another leader committed a write while the old leader held its lease: a lease read there would be stale")
	}
}

func TestLeaderLosesItsLeaseWhenItStepsDownForAVote(t *testing.T) {
	clock := newManualClock()
	leader := newClockedLeader(t, clock, DefaultConfig(0, threePeers), 1)
	ackHeartbeat(leader, 1, heartbeatSend{at: clock.Now()})
	if !leader.LeaseHeld(1) {
		t.Fatal("no lease after an ack")
	}
	leader.HandleRequestVote(requestVote(2, 1, 5, 1))
	if leader.LeaseHeld(1) {
		t.Fatal("still held the term-1 lease after taking term 2 from a vote request")
	}
}
