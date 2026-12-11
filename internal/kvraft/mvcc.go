package kvraft

import (
	"math"

	"github.com/theaveasso/YAD/internal/kv"
)

const (
	versionValue     byte = 1
	versionTombstone byte = 2
	newestSnapshot        = math.MaxUint64
)

type shardTxnState struct {
	Clock     uint64
	Watermark uint64
	Outcomes  map[uint64]CommitOutcome
}

func (txnState shardTxnState) clone() shardTxnState {
	copied := txnState
	copied.Outcomes = nil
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

func decodeVersion(stored []byte) (value []byte, tombstone bool) {
	if len(stored) == 0 || stored[0] == versionTombstone {
		return nil, true
	}
	return stored[1:], false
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
	value, tombstone := decodeVersion(pair.Value)
	return value, commitTs, !tombstone, nil
}

func (server *Server) newestValue(shard int, key []byte) ([]byte, error) {
	value, _, found, err := server.visibleVersion(shard, key, newestSnapshot)
	if err == nil && !found {
		err = kv.ErrNotFound
	}
	return value, err
}

func (server *Server) newestCommitTs(shard int, key []byte) (uint64, error) {
	_, commitTs, _, err := server.visibleVersion(shard, key, newestSnapshot)
	return commitTs, err
}

func (server *Server) writeVersions(shard int, writes []TxnWrite) (uint64, error) {
	txnState := &server.state.Txn[shard]
	commitTs := txnState.Clock + 1
	puts := make([]kv.KV, 0, len(writes))
	for _, write := range writes {
		puts = append(puts, kv.KV{Key: storageKey(shard, write.Key, commitTs), Value: encodeVersion(write.Value, write.Delete)})
	}
	if err := writeAll(server.store, puts, nil); err != nil {
		return 0, err
	}
	txnState.Clock = commitTs
	return commitTs, nil
}
