package kvraft

import (
	"encoding/json"
	"errors"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

// Isolation is how strictly a transaction's commit is checked.
type Isolation string

const (
	IsolationSnapshot     Isolation = "snapshot"
	IsolationSerializable Isolation = "serializable"
)

const (
	AbortWriteConflict   = "write_conflict"
	AbortReadConflict    = "read_conflict"
	AbortSnapshotTooOld  = "snapshot_too_old"
	AbortInvalidSnapshot = "invalid_snapshot"

	AbortReadRangeConflict = "read_range_conflict"
	AbortValidationTooLong = "validation_too_long"
	AbortRangesNotEnabled  = "ranges_not_enabled"
)

const (
	maxCommitRanges = 256
	maxCommitReads  = 4096
	maxCommitWrites = 4096
)

var (
	ErrCrossShard         = errors.New("kvraft: a transaction's keys must all be in its snapshot's shard")
	ErrBadCommit          = errors.New("kvraft: a commit needs a valid shard, 1 to 4096 writes, at most 4096 reads and 256 ranges, isolation snapshot or serializable, and a client ID")
	ErrSnapshotAhead      = errors.New("kvraft: this node has not applied that snapshot yet")
	ErrSnapshotTooOld     = errors.New("kvraft: snapshot too old, its versions were vacuumed")
	ErrIsolationTooWeak   = errors.New("kvraft: this cluster only accepts serializable commits (--min-isolation serializable)")
	ErrRangesNotEnabled   = errors.New("kvraft: this group does not take ranged commits yet: a replica may run an older YAD")
	ErrRangesNotSupported = errors.New("kvraft: the server is an older YAD without ranged commits; nothing was committed")
	ErrBadRange           = errors.New("kvraft: a range must start with a complete {tag} and end after its start, at most at the end of that tag")
	errStaleRequest       = errors.New("kvraft: a newer request from this client was already applied")
)

// TxnWrite is one buffered write of a transaction; Delete writes a tombstone.
type TxnWrite struct {
	Key    []byte
	Value  []byte
	Delete bool
}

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

func routingKey(command Command) []byte {
	if len(command.Writes) > 0 {
		return command.Writes[0].Key
	}
	if len(command.Reads) > 0 {
		return command.Reads[0]
	}
	return command.Key
}

func checkSingleShard(command Command) error {
	validIsolation := command.Isolation == "" || command.Isolation == IsolationSnapshot || command.Isolation == IsolationSerializable
	if command.Shard < 0 || command.Shard >= shardctrl.NumShards || len(command.Writes) == 0 || !validIsolation {
		return ErrBadCommit
	}
	if len(command.Writes) > maxCommitWrites || len(command.Reads) > maxCommitReads || len(command.ReadRanges) > maxCommitRanges {
		return ErrBadCommit
	}
	for _, write := range command.Writes {
		if len(write.Key) == 0 {
			return kv.ErrEmptyKey
		}
		if shardctrl.ShardOf(write.Key) != command.Shard {
			return ErrCrossShard
		}
	}
	for _, key := range command.Reads {
		if shardctrl.ShardOf(key) != command.Shard {
			return ErrCrossShard
		}
	}
	for _, keyRange := range command.ReadRanges {
		if !keyRange.valid() {
			return ErrBadCommit
		}
		if shardctrl.ShardOf(keyRange.Start) != command.Shard {
			return ErrCrossShard
		}
	}
	if command.ClientID == 0 {
		return ErrBadCommit
	}
	return nil
}

func (server *Server) applyBegin(command Command) applyResult {
	result := applyResult{requestID: command.RequestID}
	shard := shardctrl.ShardOf(command.Key)
	if !server.state.serves(shard) {
		result.err = ErrWrongGroup
		return result
	}
	result.value, result.err = json.Marshal(BeginResult{Shard: shard, Snapshot: server.state.Txn[shard].Clock})
	return result
}

func (server *Server) applyCommit(command Command) applyResult {
	result := applyResult{requestID: command.RequestID}
	if result.err = checkSingleShard(command); result.err != nil {
		return result
	}
	shard := command.Shard
	state := &server.state
	if !state.serves(shard) {
		result.err = ErrWrongGroup
		return result
	}
	txnState := &state.Txn[shard]
	if state.isDuplicate(shard, command) {
		previous, found := txnState.Outcomes[command.ClientID]
		if !found || previous.Sequence != command.Sequence {
			result.err = errStaleRequest
			return result
		}
		result.value, result.err = json.Marshal(previous)
		return result
	}
	outcome := CommitOutcome{Sequence: command.Sequence}
	reason, err := server.commitConflict(command)
	if errors.Is(err, errFeedHole) {
		result.err = err
		return result
	}
	if err != nil {
		panic(err)
	}
	outcome.Reason = reason
	if outcome.Reason == "" && len(command.Writes) > 0 {
		if outcome.CommitTs, err = server.writeVersions(shard, command.Writes, true); err != nil {
			panic(err)
		}
	}
	outcome.Committed = outcome.Reason == ""
	state.remember(shard, command)
	if command.ClientID != 0 {
		if txnState.Outcomes == nil {
			txnState.Outcomes = map[uint64]CommitOutcome{}
		}
		txnState.Outcomes[command.ClientID] = outcome
	}
	result.value, result.err = json.Marshal(outcome)
	return result
}

func (server *Server) commitConflict(command Command) (string, error) {
	txnState := server.state.Txn[command.Shard]
	switch {
	case len(command.ReadRanges) > 0 && server.state.Protocol < protocolRanges:
		return AbortRangesNotEnabled, nil
	case command.Snapshot > txnState.Clock:
		return AbortInvalidSnapshot, nil
	case command.Snapshot < txnState.Watermark:
		return AbortSnapshotTooOld, nil
	}
	if !server.options.skipWriteConflictCheck {
		for _, write := range command.Writes {
			if changed, err := server.changedSince(command.Shard, write.Key, command.Snapshot); changed || err != nil {
				return AbortWriteConflict, err
			}
		}
	}
	if command.Isolation == IsolationSerializable {
		for _, key := range command.Reads {
			if changed, err := server.changedSince(command.Shard, key, command.Snapshot); changed || err != nil {
				return AbortReadConflict, err
			}
		}
		if !server.options.skipRangeValidation {
			return server.rangeConflict(command.Shard, command.Snapshot, command.ReadRanges)
		}
	}
	return "", nil
}

func (server *Server) changedSince(shard int, key []byte, snapshot uint64) (bool, error) {
	newest, err := server.newestCommitTs(shard, key)
	return newest > snapshot, err
}

func (server *Server) snapshotGet(command Command) ([]byte, error) {
	shard := command.Shard
	if shardctrl.ShardOf(command.Key) != shard {
		return nil, ErrCrossShard
	}
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	if !server.state.serves(shard) {
		return nil, ErrWrongGroup
	}
	txnState := server.state.Txn[shard]
	switch {
	case command.Snapshot > txnState.Clock:
		return nil, ErrSnapshotAhead
	case command.Snapshot < txnState.Watermark:
		return nil, ErrSnapshotTooOld
	}
	value, _, found, err := server.visibleVersion(shard, command.Key, command.Snapshot)
	if err == nil && !found {
		err = kv.ErrNotFound
	}
	return value, err
}

func (server *Server) snapshotScan(command Command) (SnapshotPage, error) {
	keyRange := KeyRange{Start: command.Key, End: command.End}
	if !keyRange.valid() {
		return SnapshotPage{}, ErrBadRange
	}
	shard := command.Shard
	if shardctrl.ShardOf(keyRange.Start) != shard {
		return SnapshotPage{}, ErrCrossShard
	}
	limit := command.Limit
	if limit <= 0 || limit > maxChangesPerRead {
		limit = maxChangesPerRead
	}
	if server.options.maxScanPage > 0 {
		limit = min(limit, server.options.maxScanPage)
	}
	if !server.state.serves(shard) {
		return SnapshotPage{}, ErrWrongGroup
	}
	txnState := server.state.Txn[shard]
	switch {
	case command.Snapshot > txnState.Clock:
		return SnapshotPage{}, ErrSnapshotAhead
	case command.Snapshot < txnState.Watermark:
		return SnapshotPage{}, ErrSnapshotTooOld
	}
	return server.visibleRange(shard, command.Snapshot, storageKey(shard, keyRange.Start, latestPosition), storageKey(shard, keyRange.End, latestPosition), limit)
}

func (server *Server) readScan(command Command) ([]byte, error) {
	server.stateMu.RLock()
	page, err := server.snapshotScan(command)
	server.stateMu.RUnlock()
	if err != nil {
		return nil, err
	}
	return json.Marshal(page)
}
