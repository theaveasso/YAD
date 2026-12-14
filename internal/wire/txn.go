// Package wire holds what the server and its HTTP clients both see: request and response types, header names and errors.
package wire

import (
	"bytes"
	"errors"
)

// Isolation is how strictly a transaction's commit is checked.
type Isolation string

const (
	IsolationSnapshot     Isolation = "snapshot"
	IsolationSerializable Isolation = "serializable"
)

// Why a commit aborted, as CommitOutcome.Reason carries it.
const (
	AbortWriteConflict     = "write_conflict"
	AbortReadConflict      = "read_conflict"
	AbortSnapshotTooOld    = "snapshot_too_old"
	AbortInvalidSnapshot   = "invalid_snapshot"
	AbortReadRangeConflict = "read_range_conflict"
	AbortValidationTooLong = "validation_too_long"
	AbortRangesNotEnabled  = "ranges_not_enabled"
)

var (
	ErrCrossShard         = errors.New("kvraft: a transaction's keys must all be in its snapshot's shard")
	ErrBadCommit          = errors.New("kvraft: a commit needs a valid shard, 1 to 4096 writes, at most 4096 reads and 256 ranges, isolation snapshot or serializable, and a client ID")
	ErrSnapshotTooOld     = errors.New("kvraft: snapshot too old, its versions were vacuumed")
	ErrIsolationTooWeak   = errors.New("kvraft: this cluster only accepts serializable commits (--min-isolation serializable)")
	ErrRangesNotSupported = errors.New("kvraft: the server is an older YAD without ranged commits; nothing was committed")
	ErrBadRange           = errors.New("kvraft: a range must start with a complete {tag} and end after its start, at most at the end of that tag")
)

// BeginResult is a transaction's snapshot: the shard it lives in and the shard clock it reads at.
type BeginResult struct {
	Shard    int    `json:"shard"`
	Snapshot uint64 `json:"snapshot"`
}

// CommitOutcome is what a commit did; Reason says why it aborted.
type CommitOutcome struct {
	Sequence  uint64 `json:"-"`
	Committed bool   `json:"committed"`
	CommitTs  uint64 `json:"commitTs,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// KeyRange is the user keys from Start up to, not including, End; both inside one {tag}, so in one shard.
type KeyRange struct {
	Start []byte `json:"start"`
	End   []byte `json:"end"`
}

// PrefixRange is every key that starts with prefix.
func PrefixRange(prefix []byte) KeyRange {
	return KeyRange{Start: bytes.Clone(prefix), End: PrefixEnd(prefix)}
}

// PrefixEnd is the first key after every key that starts with prefix; nil when there is none.
func PrefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for len(end) > 0 && end[len(end)-1] == 0xFF {
		end = end[:len(end)-1]
	}
	if len(end) == 0 {
		return nil
	}
	end[len(end)-1]++
	return end
}

// LeadingTag is the {tag} a key starts with, braces included; nil when it starts with none.
func LeadingTag(key []byte) []byte {
	if len(key) == 0 || key[0] != '{' {
		return nil
	}
	closing := bytes.IndexByte(key, '}')
	if closing <= 1 {
		return nil
	}
	return key[:closing+1]
}

// Valid reports whether the range starts with a {tag} and ends after its start, no further than the end of that tag.
func (keyRange KeyRange) Valid() bool {
	tag := LeadingTag(keyRange.Start)
	if tag == nil || bytes.Compare(keyRange.Start, keyRange.End) >= 0 {
		return false
	}
	return bytes.Compare(keyRange.End, PrefixEnd(tag)) <= 0
}

// Contains reports whether key is inside the range.
func (keyRange KeyRange) Contains(key []byte) bool {
	return bytes.Compare(key, keyRange.Start) >= 0 && bytes.Compare(key, keyRange.End) < 0
}

// CommitWrite is one write of a commit request; Delete writes a tombstone.
type CommitWrite struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

// CommitRequest is the body of POST /txn/commit: the snapshot, the isolation, what was read and what to write.
type CommitRequest struct {
	Shard     int           `json:"shard"`
	Snapshot  uint64        `json:"snapshot"`
	Isolation Isolation     `json:"isolation,omitempty"`
	Reads     []string      `json:"reads,omitempty"`
	Ranges    []KeyRange    `json:"ranges,omitempty"`
	Writes    []CommitWrite `json:"writes"`
}
