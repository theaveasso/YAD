package raft

import "testing"

func TestStatsReportTheLogAndItsPersistence(t *testing.T) {
	node := mustNode(NewNode(DefaultConfig(0, []int{0}), nil, NewMemoryPersister(), nil))
	node.mu.Lock()
	node.currentTerm = 1
	node.becomeLeader()
	node.mu.Unlock()
	for range 5 {
		node.Propose([]byte("command"))
	}
	stats := node.Stats()
	if stats.LogEntries != 5 {
		t.Fatalf("LogEntries = %d after 5 proposals, want 5", stats.LogEntries)
	}
	if stats.Persists < 5 || stats.StateBytes == 0 {
		t.Fatalf("stats = %+v; want at least 5 persists and the state's size", stats)
	}
}
