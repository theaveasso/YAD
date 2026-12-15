package raft

import (
	"testing"
	"time"
)

func TestANewLeaderCommitsWhatItsPredecessorCommittedWithoutNewProposals(t *testing.T) {
	cluster := newConfiguredTestCluster(t, 3, func(config *Config) {
		config.HeartbeatInterval = 100 * time.Millisecond
		config.ElectionTimeoutMin = 400 * time.Millisecond
		config.ElectionTimeoutMax = 600 * time.Millisecond
	})
	leaderID := cluster.checkOneLeader()
	cluster.one("before", 3)
	carrier, behind := (leaderID+1)%3, (leaderID+2)%3
	cluster.network.Disconnect(behind)

	leader := cluster.node(leaderID)
	index, _, _ := leader.Propose([]byte("stranded"))
	deadline := time.Now().Add(time.Second)
	for commitIndexOf(leader) < index && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cluster.crash(leaderID)
	if learned := commitIndexOf(cluster.node(carrier)); learned >= index {
		t.Fatalf("setup: the follower already learned commit index %d before the leader crashed", learned)
	}
	cluster.network.Connect(behind)

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cluster.mu.Lock()
		applied := len(cluster.applied[carrier])
		cluster.mu.Unlock()
		if applied >= index {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("entry %d, committed by the old leader, was never applied on node %d: a new leader commits nothing of an earlier term until it commits an entry of its own", index, carrier)
}

func commitIndexOf(node *Node) int {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.commitIndex
}
