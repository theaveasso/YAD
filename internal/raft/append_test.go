package raft

import (
	"slices"
	"testing"
)

func appendRequest(term, prevLogIndex, prevLogTerm int, entryTerms []int, leaderCommit int) AppendEntriesArgs {
	var entries []LogEntry
	for _, entryTerm := range entryTerms {
		entries = append(entries, LogEntry{Term: entryTerm})
	}
	return AppendEntriesArgs{Term: term, LeaderID: 1, PrevLogIndex: prevLogIndex, PrevLogTerm: prevLogTerm, Entries: entries, LeaderCommit: leaderCommit}
}

func assertLog(t *testing.T, node *Node, want ...int) {
	t.Helper()
	if got := logTerms(node); !slices.Equal(got, want) {
		t.Fatalf("log terms = %v, want %v", got, want)
	}
}

func TestAppendOldTerm(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm = 3
	reply := node.HandleAppendEntries(appendRequest(2, 0, 0, nil, 0))
	if reply.Success || reply.Term != 3 {
		t.Fatalf("reply = %+v, want refused with term 3", reply)
	}
}

func TestAppendHeartbeatResetsTimer(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm = 1
	before := node.electionDeadline
	if reply := node.HandleAppendEntries(appendRequest(1, 1, 1, nil, 0)); !reply.Success {
		t.Fatalf("heartbeat refused: %+v", reply)
	}
	if node.electionDeadline == before {
		t.Fatal("heartbeat did not reset the election deadline")
	}
	assertLog(t, node, 1)
}

func TestAppendMissingPrev(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm = 1
	if reply := node.HandleAppendEntries(appendRequest(1, 3, 1, []int{1}, 0)); reply.Success {
		t.Fatal("accepted entries after index 3, but the log only has 1 entry")
	}
	assertLog(t, node, 1)
}

func TestAppendPrevTermMismatch(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1)
	node.currentTerm = 2
	if reply := node.HandleAppendEntries(appendRequest(2, 2, 2, []int{2}, 0)); reply.Success {
		t.Fatal("accepted entries though our entry at index 2 has term 1, not 2")
	}
	assertLog(t, node, 1, 1)
}

func TestAppendAppends(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1)
	node.currentTerm = 1
	if reply := node.HandleAppendEntries(appendRequest(1, 1, 1, []int{1, 1}, 0)); !reply.Success {
		t.Fatalf("refused a valid append: %+v", reply)
	}
	assertLog(t, node, 1, 1, 1)
}

func TestAppendTruncatesConflict(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 2, 2)
	node.currentTerm = 3
	if reply := node.HandleAppendEntries(appendRequest(3, 2, 1, []int{3}, 0)); !reply.Success {
		t.Fatalf("refused a valid append: %+v", reply)
	}
	assertLog(t, node, 1, 1, 3)
}

func TestAppendIdempotent(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm = 1
	if reply := node.HandleAppendEntries(appendRequest(1, 1, 1, []int{1}, 0)); !reply.Success {
		t.Fatalf("refused a valid append: %+v", reply)
	}
	assertLog(t, node, 1, 1, 1)
}

func TestAppendAdvancesCommit(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm = 1
	node.HandleAppendEntries(appendRequest(1, 2, 1, []int{1}, 5))
	if node.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 (min of leaderCommit 5 and last new entry 3)", node.commitIndex)
	}
}

func TestAppendNeverLowersCommit(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm, node.commitIndex = 1, 2
	node.HandleAppendEntries(appendRequest(1, 1, 1, nil, 1))
	if node.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2 (a stale leaderCommit must not lower it)", node.commitIndex)
	}
}

func TestAppendCandidateStepsDown(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	node.currentTerm, node.role = 2, Candidate
	node.HandleAppendEntries(appendRequest(2, 0, 0, nil, 0))
	if node.role != Follower {
		t.Fatalf("role = %v, want follower after hearing from a leader in the same term", node.role)
	}
}
