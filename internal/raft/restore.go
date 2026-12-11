package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
)

// SeedFromSnapshot writes a restored node's starting state into an empty persister; the node waits for a leader before it votes.
func SeedFromSnapshot(persister Persister, index, term int, data []byte) error {
	return seedSnapshot(persister, index, term, data, true)
}

// SeedForFullRestore seeds an empty persister that votes at once: only for a node whose every peer starts from the same snapshot.
func SeedForFullRestore(persister Persister, index, term int, data []byte) error {
	return seedSnapshot(persister, index, term, data, false)
}

func seedSnapshot(persister Persister, index, term int, data []byte, waiting bool) error {
	if index < 1 || term < 1 {
		return errors.New("raft: snapshot index and term must be at least 1")
	}
	seeded := persistentState{
		CurrentTerm:      term,
		VotedFor:         -1,
		Log:              []LogEntry{{Term: term}},
		SnapshotIndex:    index,
		SnapshotTerm:     term,
		WaitingForLeader: waiting,
	}
	return seedEmptyPersister(persister, seeded, data)
}

// MarkWaitingForLeader makes an empty persister start a node with no log that waits for a leader.
func MarkWaitingForLeader(persister Persister) error {
	seeded := persistentState{VotedFor: -1, Log: []LogEntry{{Term: 0}}, WaitingForLeader: true}
	return seedEmptyPersister(persister, seeded, nil)
}

func seedEmptyPersister(persister Persister, seeded persistentState, snapshot []byte) error {
	existing, err := persister.ReadState()
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		return errors.New("raft: persister already has state")
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(seeded); err != nil {
		return err
	}
	return persister.Save(buffer.Bytes(), snapshot)
}
