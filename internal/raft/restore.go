package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
)

// SeedFromSnapshot gives an empty persister the starting state of a node
// restored from a snapshot taken at index in term. The node then waits for a
// leader before it votes or campaigns.
func SeedFromSnapshot(persister Persister, index, term int, data []byte) error {
	existing, err := persister.ReadState()
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		return errors.New("raft: persister already has state")
	}
	if index < 1 || term < 1 {
		return errors.New("raft: snapshot index and term must be at least 1")
	}
	seeded := persistentState{
		CurrentTerm:      term,
		VotedFor:         -1,
		Log:              []LogEntry{{Term: term}},
		SnapshotIndex:    index,
		SnapshotTerm:     term,
		WaitingForLeader: true,
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(seeded); err != nil {
		return err
	}
	return persister.Save(buffer.Bytes(), data)
}
