package raft

import (
	"fmt"
	"testing"
	"time"
)

func restoreFromOldSnapshot(t *testing.T, cluster *testCluster, wiped, snapshotTerm int, oldSnapshot []byte, termBeforeWipe int) {
	t.Helper()
	cluster.crash(wiped)
	restored := NewMemoryPersister()
	if err := SeedFromSnapshot(restored, snapshotEvery, snapshotTerm, oldSnapshot); err != nil {
		t.Fatal(err)
	}
	if termBeforeWipe > 0 {
		seeded := mustNode(NewNode(DefaultConfig(wiped, cluster.peers), nil, restored, nil))
		seeded.currentTerm = termBeforeWipe
		seeded.persist()
	}
	cluster.persisters[wiped] = restored
	cluster.startNode(wiped)
	delete(cluster.crashed, wiped)
}

func expectNothingCommitted(t *testing.T, cluster *testCluster, command string, among []int) {
	t.Helper()
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		for _, id := range among {
			if index, _, isLeader := cluster.node(id).Propose([]byte(command)); isLeader {
				time.Sleep(100 * time.Millisecond)
				if count, applied := cluster.committedCount(index); count > 0 && applied == command {
					t.Fatalf("node %d committed %q at index %d with a node that lost its disk", id, command, index)
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func runStaleLeaderScenario(t *testing.T, keepTermBeforeWipe bool) {
	cluster := newTestCluster(t, 3)
	oldLeader := cluster.checkOneLeader()
	wiped, newMajority := (oldLeader+1)%3, (oldLeader+2)%3
	for number := 1; number <= snapshotEvery; number++ {
		cluster.one(fmt.Sprintf("before-%d", number), 3)
	}
	snapshotTerm := waitForSnapshotAt(t, cluster.node(wiped), snapshotEvery)
	oldSnapshot, err := cluster.persisters[wiped].ReadSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	cluster.network.Disconnect(oldLeader)
	committedIndex := cluster.one("x", 2)

	termBeforeWipe := 0
	if keepTermBeforeWipe {
		termBeforeWipe, _ = cluster.node(wiped).State()
	}
	restoreFromOldSnapshot(t, cluster, wiped, snapshotTerm, oldSnapshot, termBeforeWipe)
	time.Sleep(2 * DefaultConfig(0, nil).ElectionTimeoutMax)

	cluster.network.Disconnect(newMajority)
	cluster.network.Connect(wiped)
	cluster.network.Connect(oldLeader)
	expectNothingCommitted(t, cluster, "y", []int{oldLeader, wiped})

	cluster.network.Connect(newMajority)
	cluster.one("after", 3)
	if count, command := cluster.committedCount(committedIndex); count != 3 || command != "x" {
		t.Fatalf("index %d: %d nodes applied %q, want 3 nodes with x", committedIndex, count, command)
	}
}

func TestStaleLeaderCannotCommitWithRestoredNode(t *testing.T) {
	runStaleLeaderScenario(t, false)
}

func TestStaleLeaderCannotCommitWithRestoredNodeInLaterTerm(t *testing.T) {
	runStaleLeaderScenario(t, true)
}

func TestLeaderStepsDownWithoutQuorum(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	for _, id := range cluster.peers {
		if id != leader {
			cluster.network.Disconnect(id)
		}
	}
	time.Sleep(3 * DefaultConfig(0, nil).ElectionTimeoutMax)
	if _, isLeader := cluster.node(leader).State(); isLeader {
		t.Fatal("a leader cut off from every follower still thinks it leads")
	}
}

func TestEmptyWaitingNodeDoesNotElectWithoutCommittedEntry(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	wiped, lagging := (leader+1)%3, (leader+2)%3
	for number := 1; number <= snapshotEvery; number++ {
		cluster.one(fmt.Sprintf("before-%d", number), 3)
	}
	cluster.network.Disconnect(lagging)
	committedIndex := cluster.one("x", 2)

	cluster.crash(wiped)
	emptyDisk := NewMemoryPersister()
	if err := MarkWaitingForLeader(emptyDisk); err != nil {
		t.Fatal(err)
	}
	cluster.persisters[wiped] = emptyDisk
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
