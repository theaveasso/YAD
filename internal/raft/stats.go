package raft

import "time"

// Stats is the size of a node's log and state and the time it has spent writing them to its persister.
type Stats struct {
	LogEntries    int
	SnapshotIndex int
	StateBytes    int
	Persists      int
	PersistTime   time.Duration
}

func (node *Node) Stats() Stats {
	node.mu.Lock()
	defer node.mu.Unlock()
	return Stats{
		LogEntries:    node.lastIndex() - node.snapshotIndex,
		SnapshotIndex: node.snapshotIndex,
		StateBytes:    node.persister.StateSize(),
		Persists:      node.persists,
		PersistTime:   node.persistTime,
	}
}
