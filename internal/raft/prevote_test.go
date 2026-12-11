package raft

import (
	"testing"
	"time"
)

func preVote(term, candidateID, lastLogIndex, lastLogTerm int) RequestVoteArgs {
	args := requestVote(term, candidateID, lastLogIndex, lastLogTerm)
	args.PreVote = true
	return args
}

func TestPreVoteGrantedWithoutChangingState(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm, node.votedFor = 2, 2
	reply := node.HandleRequestVote(preVote(3, 1, 1, 1))
	if !reply.VoteGranted {
		t.Fatalf("reply = %+v, want the pre-vote granted", reply)
	}
	if node.currentTerm != 2 || node.votedFor != 2 {
		t.Fatalf("pre-vote changed state: term=%d votedFor=%d, want 2 and 2", node.currentTerm, node.votedFor)
	}
}

func TestPreVoteRefusedForCurrentTerm(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm = 3
	if reply := node.HandleRequestVote(preVote(3, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("granted a pre-vote for a term that is not newer than ours")
	}
}

func TestPreVoteRefusedForStaleLog(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 3)
	node.currentTerm = 3
	if reply := node.HandleRequestVote(preVote(4, 1, 5, 2)); reply.VoteGranted {
		t.Fatal("granted a pre-vote to a candidate whose log is behind ours")
	}
}

func TestPreVoteRefusedWhileLeaderIsAlive(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm = 2
	node.lastLeaderContact = time.Now()
	if reply := node.HandleRequestVote(preVote(3, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("granted a pre-vote although a leader was heard from moments ago")
	}
}

func TestPreVoteRefusedByLeader(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm = 2
	node.role = Leader
	if reply := node.HandleRequestVote(preVote(3, 1, 0, 0)); reply.VoteGranted {
		t.Fatal("a leader granted a pre-vote against itself")
	}
}

func TestIsolatedFollowerDoesNotInflateTerm(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	termBefore, _ := cluster.node(leader).State()

	follower := (leader + 1) % 3
	cluster.network.Disconnect(follower)
	time.Sleep(1500 * time.Millisecond)
	if term, _ := cluster.node(follower).State(); term != termBefore {
		t.Fatalf("isolated follower moved from term %d to %d, want it to stay", termBefore, term)
	}

	cluster.network.Connect(follower)
	time.Sleep(500 * time.Millisecond)
	if term, isLeader := cluster.node(leader).State(); !isLeader || term != termBefore {
		t.Fatalf("after the follower came back the leader has term=%d isLeader=%v, want term %d and still leader", term, isLeader, termBefore)
	}
}
