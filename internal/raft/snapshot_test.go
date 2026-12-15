package raft

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

func leaderWithCommitted(persister Persister, count int) *Node {
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, make(chan ApplyMsg, 100)))
	for number := 1; number <= count; number++ {
		node.log = append(node.log, LogEntry{Term: 1, Command: []byte(fmt.Sprintf("c%d", number))})
	}
	node.currentTerm = 1
	node.commitIndex = count
	node.lastApplied = count
	return node
}

func TestSnapshotTrimsLog(t *testing.T) {
	persister := NewMemoryPersister()
	node := leaderWithCommitted(persister, 5)
	node.Snapshot(3, []byte("state-up-to-3"))

	if node.snapshotIndex != 3 || node.snapshotTerm != 1 {
		t.Fatalf("snapshotIndex=%d snapshotTerm=%d, want 3 and 1", node.snapshotIndex, node.snapshotTerm)
	}
	if node.lastIndex() != 5 || len(node.log) != 3 {
		t.Fatalf("lastIndex=%d len(log)=%d, want 5 and 3 (marker + entries 4, 5)", node.lastIndex(), len(node.log))
	}
	if string(node.entryAt(4).Command) != "c4" {
		t.Fatalf("entry 4 = %q, want c4", node.entryAt(4).Command)
	}
	if snapshot, _ := persister.ReadSnapshot(); !bytes.Equal(snapshot, []byte("state-up-to-3")) {
		t.Fatalf("persisted snapshot = %q", snapshot)
	}

	restarted := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if restarted.snapshotIndex != 3 || restarted.lastIndex() != 5 || restarted.commitIndex != 3 {
		t.Fatalf("after restart snapshotIndex=%d lastIndex=%d commitIndex=%d, want 3, 5, 3", restarted.snapshotIndex, restarted.lastIndex(), restarted.commitIndex)
	}
}

func TestSnapshotIgnoresOldIndex(t *testing.T) {
	node := leaderWithCommitted(NewMemoryPersister(), 5)
	node.Snapshot(3, []byte("a"))
	node.Snapshot(2, []byte("older"))
	if node.snapshotIndex != 3 {
		t.Fatalf("snapshotIndex = %d after an older Snapshot(2), want 3", node.snapshotIndex)
	}
	node.commitIndex = 4
	node.Snapshot(5, []byte("uncommitted"))
	if node.snapshotIndex != 3 {
		t.Fatalf("snapshotIndex = %d: snapshotted past commitIndex 4", node.snapshotIndex)
	}
}

func installRequest(term, lastIncludedIndex, lastIncludedTerm int) InstallSnapshotArgs {
	return InstallSnapshotArgs{Term: term, LeaderID: 1, LastIncludedIndex: lastIncludedIndex, LastIncludedTerm: lastIncludedTerm, Data: []byte("leader-snapshot")}
}

func TestInstallSnapshotOldTerm(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1)
	node.currentTerm = 5
	reply := node.HandleInstallSnapshot(installRequest(3, 2, 1))
	if reply.Term != 5 || node.snapshotIndex != 0 {
		t.Fatalf("reply term %d, snapshotIndex %d: an old-term snapshot must be refused", reply.Term, node.snapshotIndex)
	}
}

func TestInstallSnapshotStale(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1, 1, 1)
	node.currentTerm, node.commitIndex = 1, 4
	node.HandleInstallSnapshot(installRequest(1, 3, 1))
	if node.snapshotIndex != 0 || node.lastIndex() != 5 || node.pendingSnapshot != nil {
		t.Fatalf("snapshotIndex=%d lastIndex=%d: a snapshot older than commitIndex must be ignored", node.snapshotIndex, node.lastIndex())
	}
}

func TestInstallSnapshotKeepsMatchingSuffix(t *testing.T) {
	persister := NewMemoryPersister()
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	for _, term := range []int{1, 1, 2, 2, 2} {
		node.log = append(node.log, LogEntry{Term: term})
	}
	node.currentTerm = 2
	node.HandleInstallSnapshot(installRequest(2, 3, 2))

	if node.snapshotIndex != 3 || node.snapshotTerm != 2 || node.lastIndex() != 5 {
		t.Fatalf("snapshotIndex=%d snapshotTerm=%d lastIndex=%d, want 3, 2, 5 (entries 4 and 5 kept)", node.snapshotIndex, node.snapshotTerm, node.lastIndex())
	}
	if node.commitIndex != 3 || node.lastApplied != 3 {
		t.Fatalf("commitIndex=%d lastApplied=%d, want 3 and 3", node.commitIndex, node.lastApplied)
	}
	if node.pendingSnapshot == nil || node.pendingSnapshot.SnapshotIndex != 3 || string(node.pendingSnapshot.Snapshot) != "leader-snapshot" {
		t.Fatal("the snapshot was not queued for the service")
	}
	if snapshot, _ := persister.ReadSnapshot(); string(snapshot) != "leader-snapshot" {
		t.Fatal("the snapshot was not persisted")
	}
}

func TestInstallSnapshotDiscardsConflictingLog(t *testing.T) {
	node := newUnstartedNode(0, threePeers, 1, 1, 1)
	node.currentTerm = 3
	node.HandleInstallSnapshot(installRequest(3, 5, 3))
	if node.snapshotIndex != 5 || node.lastIndex() != 5 || len(node.log) != 1 {
		t.Fatalf("snapshotIndex=%d lastIndex=%d len(log)=%d, want 5, 5, 1", node.snapshotIndex, node.lastIndex(), len(node.log))
	}
}

func TestAppendAfterSnapshotPrefix(t *testing.T) {
	node := leaderWithCommitted(NewMemoryPersister(), 5)
	node.role = Follower
	node.Snapshot(5, []byte("s"))
	reply := node.HandleAppendEntries(appendRequest(1, 3, 1, []int{1, 1, 1, 1}, 5))
	if !reply.Success || node.lastIndex() != 7 {
		t.Fatalf("reply %+v lastIndex %d: entries 4-5 are in the snapshot, 6-7 must be appended", reply, node.lastIndex())
	}
}

func paddedCommand(number int) string {
	return fmt.Sprintf("%-100s", fmt.Sprintf("command-%d", number))
}

func TestSnapshotBasic(t *testing.T) {
	cluster := newTestCluster(t, 3)
	for number := range 200 {
		cluster.one(paddedCommand(number), 3)
	}
	for id, persister := range cluster.persisters {
		if size := persister.StateSize(); size > 5000 {
			t.Fatalf("node %d persisted state is %d bytes after 200 commands of 100 bytes: the log is not being trimmed", id, size)
		}
	}
}

func TestSnapshotInstall(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.one("start", 3)
	follower := (cluster.checkOneLeader() + 1) % 3
	cluster.network.Disconnect(follower)
	for number := range 100 {
		cluster.one(fmt.Sprintf("while-away-%d", number), 2)
	}
	cluster.network.Connect(follower)
	finalIndex := cluster.one("back", 3)
	for index := 1; index <= finalIndex; index++ {
		if count, _ := cluster.committedCount(index); count != 3 {
			t.Fatalf("index %d applied on %d of 3 nodes", index, count)
		}
	}
}

func TestSnapshotInstallUnreliable(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.setUnreliable(true)
	cluster.oneWithin("start", 3, 15*time.Second)
	for round := range 5 {
		follower := (cluster.checkOneLeader() + 1 + round) % 3
		cluster.network.Disconnect(follower)
		for number := range 25 {
			cluster.oneWithin(fmt.Sprintf("round-%d-%d", round, number), 2, 15*time.Second)
		}
		cluster.network.Connect(follower)
	}
	cluster.setUnreliable(false)
	cluster.oneWithin("end", 3, 15*time.Second)
}

func TestSnapshotInstallCrash(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.one("start", 3)
	for round := range 5 {
		victim := (cluster.checkOneLeader() + 1 + round) % 3
		cluster.crash(victim)
		for number := range 25 {
			cluster.one(fmt.Sprintf("round-%d-%d", round, number), 2)
		}
		cluster.restart(victim)
		cluster.one(fmt.Sprintf("round-%d-back", round), 3)
	}
}

func TestSnapshotSurvivesRestart(t *testing.T) {
	cluster := newTestCluster(t, 3)
	middle, last := 0, 0
	for number := range 50 {
		last = cluster.one(fmt.Sprintf("before-%d", number), 3)
		if number == 24 {
			middle = last
		}
	}
	for _, id := range cluster.peers {
		cluster.crash(id)
	}
	for _, id := range cluster.peers {
		cluster.restart(id)
	}
	if index := cluster.one("after", 3); index <= last {
		t.Fatalf("index after restarting everyone = %d, want after %d", index, last)
	}
	if _, command := cluster.committedCount(middle); !strings.HasPrefix(command, "before-24") {
		t.Fatalf("index %d = %q after restart, want before-24", middle, command)
	}
}
