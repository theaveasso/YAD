package raft

import (
	"fmt"
	"testing"
	"time"
)

func TestProposeOnFollower(t *testing.T) {
	node := newUnstartedNode(0, threePeers)
	if _, _, isLeader := node.Propose([]byte("x")); isLeader {
		t.Fatal("a follower accepted a proposal")
	}
	if len(node.log) != 1 {
		t.Fatal("a follower appended a proposal to its log")
	}
}

func TestBasicAgree(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.checkOneLeader()
	previous := cluster.one("command-1", 3)
	for number := 2; number <= 3; number++ {
		index := cluster.one(fmt.Sprintf("command-%d", number), 3)
		if index != previous+1 {
			t.Fatalf("command committed at index %d, want %d", index, previous+1)
		}
		previous = index
	}
}

func TestFollowerFailure(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	cluster.one("first", 3)

	cluster.network.Disconnect((leader + 1) % 3)
	cluster.one("with-two", 2)

	leader = cluster.checkOneLeader()
	cluster.network.Disconnect((leader + 1) % 3)
	cluster.network.Disconnect((leader + 2) % 3)
	index, _, isLeader := cluster.nodes[leader].Propose([]byte("alone"))
	if !isLeader {
		return
	}
	time.Sleep(2 * time.Second)
	if count, _ := cluster.committedCount(index); count > 0 {
		t.Fatalf("index %d committed on %d nodes with only 1 of 3 connected", index, count)
	}
}

func TestLeaderFailure(t *testing.T) {
	cluster := newTestCluster(t, 3)
	firstLeader := cluster.checkOneLeader()
	cluster.one("first", 3)

	cluster.network.Disconnect(firstLeader)
	cluster.one("after-leader-died", 2)
	cluster.one("still-working", 2)
}

func TestRejoinAfterPartition(t *testing.T) {
	cluster := newTestCluster(t, 3)
	oldLeader := cluster.checkOneLeader()
	cluster.one("shared", 3)

	cluster.network.Disconnect(oldLeader)
	for number := range 3 {
		cluster.nodes[oldLeader].Propose([]byte(fmt.Sprintf("lost-%d", number)))
	}

	cluster.one("majority-1", 2)
	cluster.one("majority-2", 2)

	cluster.network.Connect(oldLeader)
	cluster.one("after-heal", 3)

	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	for id, messages := range cluster.applied {
		for _, message := range messages {
			if len(message.Command) >= 5 && string(message.Command[:5]) == "lost-" {
				t.Fatalf("node %d applied %q at index %d: an uncommitted entry from the old leader survived", id, message.Command, message.Index)
			}
		}
	}
}

func TestBackupFastEnough(t *testing.T) {
	cluster := newTestCluster(t, 5)
	leader := cluster.checkOneLeader()
	cluster.one("shared", 5)

	minority := []int{leader, (leader + 1) % 5}
	for _, id := range minority {
		cluster.network.Disconnect(id)
	}
	for number := range 50 {
		cluster.nodes[leader].Propose([]byte(fmt.Sprintf("lost-%d", number)))
	}
	for number := range 50 {
		cluster.one(fmt.Sprintf("majority-%d", number), 3)
	}

	newLeader := cluster.checkOneLeader()
	for _, id := range minority {
		cluster.network.Connect(id)
	}
	cluster.network.Disconnect(newLeader)
	cluster.checkOneLeader()
	cluster.one("converged", 4)
}

func leaderForUnitTest(logTerms ...int) *Node {
	node := newUnstartedNode(0, threePeers, logTerms...)
	node.currentTerm = 3
	node.role = Leader
	return node
}

func TestAdvanceCommitOnlyCurrentTerm(t *testing.T) {
	node := leaderForUnitTest(1, 2)
	node.matchIndex[1], node.matchIndex[2] = 2, 0
	node.advanceCommitIndex()
	if node.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0: an entry from an older term was committed by counting replicas (Figure 8)", node.commitIndex)
	}

	node.log = append(node.log, LogEntry{Term: 3})
	node.matchIndex[1] = 3
	node.advanceCommitIndex()
	if node.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 once a current-term entry is on a majority", node.commitIndex)
	}
}

func TestAppendReplySuccessUpdatesIndexes(t *testing.T) {
	node := leaderForUnitTest(3, 3, 3)
	node.nextIndex[1], node.matchIndex[1] = 2, 0
	args := AppendEntriesArgs{Term: 3, PrevLogIndex: 1, Entries: []LogEntry{{Term: 3}, {Term: 3}}}
	node.handleAppendEntriesReply(1, args, AppendEntriesReply{Term: 3, Success: true}, heartbeatSend{})
	if node.matchIndex[1] != 3 || node.nextIndex[1] != 4 {
		t.Fatalf("matchIndex=%d nextIndex=%d, want 3 and 4", node.matchIndex[1], node.nextIndex[1])
	}
	if node.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 (leader + peer 1 is a majority of 3)", node.commitIndex)
	}
}

func TestAppendReplyFailureBacksUp(t *testing.T) {
	node := leaderForUnitTest(3, 3, 3)
	node.nextIndex[1] = 3
	args := AppendEntriesArgs{Term: 3, PrevLogIndex: 2}
	node.handleAppendEntriesReply(1, args, AppendEntriesReply{Term: 3}, heartbeatSend{})
	if node.nextIndex[1] != 2 {
		t.Fatalf("nextIndex = %d, want 2 after a refusal", node.nextIndex[1])
	}
	node.nextIndex[1] = 1
	node.handleAppendEntriesReply(1, AppendEntriesArgs{Term: 3}, AppendEntriesReply{Term: 3}, heartbeatSend{})
	if node.nextIndex[1] != 1 {
		t.Fatalf("nextIndex = %d, must never go below 1", node.nextIndex[1])
	}
}

func TestAppendReplyHigherTermStepsDown(t *testing.T) {
	node := leaderForUnitTest(3)
	node.handleAppendEntriesReply(1, AppendEntriesArgs{Term: 3}, AppendEntriesReply{Term: 5}, heartbeatSend{})
	if node.role != Follower || node.currentTerm != 5 {
		t.Fatalf("role=%v term=%d, want follower in term 5", node.role, node.currentTerm)
	}
}

func TestStaleAppendReplyIgnored(t *testing.T) {
	node := leaderForUnitTest(3, 3, 3)
	node.nextIndex[1], node.matchIndex[1] = 3, 1
	staleArgs := AppendEntriesArgs{Term: 2, PrevLogIndex: 1, Entries: []LogEntry{{Term: 3}, {Term: 3}}}

	node.handleAppendEntriesReply(1, staleArgs, AppendEntriesReply{Term: 2, Success: true}, heartbeatSend{})
	node.handleAppendEntriesReply(1, staleArgs, AppendEntriesReply{Term: 2}, heartbeatSend{})
	if node.nextIndex[1] != 3 || node.matchIndex[1] != 1 || node.commitIndex != 0 {
		t.Fatalf("nextIndex=%d matchIndex=%d commitIndex=%d, want 3, 1, 0: a reply from term 2 changed term-3 state", node.nextIndex[1], node.matchIndex[1], node.commitIndex)
	}
}
