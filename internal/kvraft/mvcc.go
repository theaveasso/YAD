package kvraft

import (
	"bytes"
	"errors"
	"maps"

	"github.com/theaveasso/YAD/internal/kv"
)

// ErrStorageFormat means stored data or a snapshot was written by an older, incompatible YAD.
var ErrStorageFormat = errors.New("kvraft: data is not in this version's storage format (written by an older YAD?); start from an empty disk")

const vacuumChunk = 1024

type limitScanner interface {
	ScanLimit(start, end []byte, limit int) ([]kv.KV, error)
}

const (
	versionValue     byte = 1
	versionTombstone byte = 2
)

type shardTxnState struct {
	Clock      uint64
	Watermark  uint64
	Outcomes   map[uint64]CommitOutcome
	VacuumFrom []byte
	VacuumKept bool
	FeedFloor  uint64
	Holds      map[uint64]snapshotHold
}

type snapshotHold struct {
	At    uint64
	Until int64
}

func (txnState shardTxnState) clone() shardTxnState {
	copied := txnState
	copied.Outcomes = nil
	copied.VacuumFrom = bytes.Clone(txnState.VacuumFrom)
	copied.Holds = maps.Clone(txnState.Holds)
	for clientID, outcome := range txnState.Outcomes {
		if copied.Outcomes == nil {
			copied.Outcomes = map[uint64]CommitOutcome{}
		}
		copied.Outcomes[clientID] = outcome
	}
	return copied
}

type firstFinder interface {
	First(start, end []byte) (kv.KV, bool, error)
}

func encodeVersion(value []byte, tombstone bool) []byte {
	if tombstone {
		return []byte{versionTombstone}
	}
	return append([]byte{versionValue}, value...)
}

func decodeVersion(stored []byte) (value []byte, tombstone bool, err error) {
	switch {
	case len(stored) == 1 && stored[0] == versionTombstone:
		return nil, true, nil
	case len(stored) >= 1 && stored[0] == versionValue:
		return stored[1:], false, nil
	}
	return nil, false, ErrStorageFormat
}

func scanLimit(store kv.Store, start, end []byte, limit int) ([]kv.KV, error) {
	if scanner, ok := store.(limitScanner); ok {
		return scanner.ScanLimit(start, end, limit)
	}
	pairs, err := store.Scan(start, end)
	return pairs[:min(len(pairs), limit)], err
}

func keyVersionsEnd(shard int, userKey []byte) []byte {
	return append(storageKey(shard, userKey, 0), 0x00)
}

func firstInRange(store kv.Store, start, end []byte) (kv.KV, bool, error) {
	if finder, ok := store.(firstFinder); ok {
		return finder.First(start, end)
	}
	pairs, err := store.Scan(start, end)
	if err != nil || len(pairs) == 0 {
		return kv.KV{}, false, err
	}
	return pairs[0], true, nil
}

func (server *Server) visibleVersion(shard int, key []byte, snapshot uint64) (value []byte, commitTs uint64, found bool, err error) {
	pair, exists, err := firstInRange(server.store, storageKey(shard, key, snapshot), keyVersionsEnd(shard, key))
	if err != nil || !exists {
		return nil, 0, false, err
	}
	_, _, commitTs, err = parseStorageKey(pair.Key)
	if err != nil {
		return nil, 0, false, err
	}
	value, tombstone, err := decodeVersion(pair.Value)
	if err != nil {
		return nil, 0, false, err
	}
	return value, commitTs, !tombstone, nil
}

func (server *Server) newestValue(shard int, key []byte) ([]byte, error) {
	value, _, found, err := server.visibleVersion(shard, key, server.state.Txn[shard].Clock)
	if err == nil && !found {
		err = kv.ErrNotFound
	}
	return value, err
}

func (server *Server) newestCommitTs(shard int, key []byte) (uint64, error) {
	_, commitTs, _, err := server.visibleVersion(shard, key, server.state.Txn[shard].Clock)
	return commitTs, err
}

func appliedVersions(pairs []kv.KV, clocks [len(groupState{}.Txn)]uint64) []kv.KV {
	applied := pairs[:0]
	for _, pair := range pairs {
		shard, commitTs, err := parseFeedKey(pair.Key)
		if err != nil {
			shard, _, commitTs, err = parseStorageKey(pair.Key)
		}
		if err == nil && shard < len(clocks) && commitTs > clocks[shard] {
			continue
		}
		applied = append(applied, pair)
	}
	return applied
}

func (state *groupState) clocks() (clocks [len(groupState{}.Txn)]uint64) {
	for shard, txnState := range state.Txn {
		clocks[shard] = txnState.Clock
	}
	return clocks
}

func (server *Server) writeVersions(shard int, writes []TxnWrite, txn bool) (uint64, error) {
	txnState := &server.state.Txn[shard]
	commitTs := txnState.Clock + 1
	puts := make([]kv.KV, 0, len(writes)+1)
	for _, write := range writes {
		puts = append(puts, kv.KV{Key: storageKey(shard, write.Key, commitTs), Value: encodeVersion(write.Value, write.Delete)})
	}
	puts = append(puts, kv.KV{Key: feedKey(shard, commitTs), Value: encodeEvent(txn, writes)})
	if err := writeAll(server.store, puts, nil); err != nil {
		return 0, err
	}
	txnState.Clock = commitTs
	server.signalFeed()
	return commitTs, nil
}
