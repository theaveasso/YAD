package raft

import "testing"

var threePeers = []int{0, 1, 2}

func requestVote(term, candidateID, lastLogIndex, lastLogTerm int) RequestVoteArgs {
	return RequestVoteArgs{Term: term, CandidateID: candidateID, LastLogIndex: lastLogIndex, LastLogTerm: lastLogTerm}
}

func TestRequestVoteGrants(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm = 1
	reply := node.HandleRequestVote(requestVote(2, 1, 1, 1))
	if !reply.VoteGranted || reply.Term != 2 {
		t.Fatalf("reply = %+v, want granted in term 2", reply)
	}
	if node.currentTerm != 2 || node.votedFor != 1 {
		t.Fatalf("node term=%d votedFor=%d, want 2 and 1", node.currentTerm, node.votedFor)
	}
}

func TestRequestVoteOldTerm(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm = 3
	reply := node.HandleRequestVote(requestVote(2, 1, 0, 0))
	if reply.VoteGranted || reply.Term != 3 {
		t.Fatalf("reply = %+v, want refused with term 3", reply)
	}
}

func TestRequestVoteAlreadyVoted(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm, node.votedFor = 2, 1
	if reply := node.HandleRequestVote(requestVote(2, 2, 0, 0)); reply.VoteGranted {
		t.Fatal("granted a second vote in the same term to a different candidate")
	}
}

func TestRequestVoteSameCandidateTwice(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm, node.votedFor = 2, 1
	if reply := node.HandleRequestVote(requestVote(2, 1, 0, 0)); !reply.VoteGranted {
		t.Fatal("refused the candidate it already voted for (the first reply may have been lost)")
	}
}

func TestRequestVoteCandidateLogOlderTerm(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 3)
	node.currentTerm = 3
	if reply := node.HandleRequestVote(requestVote(4, 1, 5, 2)); reply.VoteGranted {
		t.Fatal("granted to a candidate whose last log term (2) is older than ours (3), even though its log is longer")
	}
}

func TestRequestVoteCandidateLogShorter(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm = 1
	if reply := node.HandleRequestVote(requestVote(2, 1, 2, 1)); reply.VoteGranted {
		t.Fatal("granted to a candidate with the same last term but a shorter log")
	}
}

func TestRequestVoteHigherTermStepsDown(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 2)
	node.currentTerm, node.role, node.votedFor = 2, Leader, 0
	reply := node.HandleRequestVote(requestVote(4, 1, 1, 1))
	if reply.VoteGranted {
		t.Fatal("granted to a candidate whose log is behind")
	}
	if node.role != Follower || node.currentTerm != 4 || node.votedFor != -1 {
		t.Fatalf("node role=%v term=%d votedFor=%d, want follower, 4, -1", node.role, node.currentTerm, node.votedFor)
	}
}

func TestRequestVoteResetsTimerOnlyWhenGranted(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm = 1

	before := node.electionDeadline
	node.HandleRequestVote(requestVote(1, 1, 0, 0))
	if node.electionDeadline != before {
		t.Fatal("election deadline moved on a refused vote")
	}

	node.HandleRequestVote(requestVote(2, 2, 1, 1))
	if node.electionDeadline == before {
		t.Fatal("election deadline did not move on a granted vote")
	}
}

func TestRequestVoteNewerLastTermWinsEvenIfShorter(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm = 3
	if reply := node.HandleRequestVote(requestVote(4, 1, 2, 3)); !reply.VoteGranted {
		t.Fatal("refused a candidate whose last log term (3) is newer than ours (1) because its log is shorter: the last term must decide first")
	}
}
