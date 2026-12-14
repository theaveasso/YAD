package kvclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/theaveasso/YAD/internal/wire"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

// RemoteTxn is a single-shard transaction: reads at its snapshot, writes buffered here until Commit.
type RemoteTxn struct {
	ctx       context.Context
	store     *RemoteStore
	isolation wire.Isolation
	started   wire.BeginResult
	reads     []string
	readSeen  map[string]bool
	ranges    []wire.KeyRange
	writes    []wire.CommitWrite
	written   map[string]int
}

// Begin starts a transaction in the shard of key; every key it touches must be in that shard.
func (store *RemoteStore) Begin(key []byte, isolation wire.Isolation) (*RemoteTxn, error) {
	return store.BeginContext(context.Background(), key, isolation)
}

// BeginContext starts a transaction in key's shard; every later call of the transaction uses ctx.
func (store *RemoteStore) BeginContext(ctx context.Context, key []byte, isolation wire.Isolation) (*RemoteTxn, error) {
	body, err := store.do(ctx, http.MethodPost, "/txn/begin?key="+url.QueryEscape(string(key)), nil)
	if err != nil {
		return nil, err
	}
	txn := &RemoteTxn{ctx: ctx, store: store, isolation: isolation, readSeen: map[string]bool{}, written: map[string]int{}}
	if err := json.Unmarshal(body, &txn.started); err != nil {
		return nil, err
	}
	return txn, nil
}

// Snapshot is the shard and the shard clock this transaction reads at.
func (txn *RemoteTxn) Snapshot() wire.BeginResult {
	return txn.started
}

func (txn *RemoteTxn) checkShard(key []byte) error {
	if shardctrl.ShardOf(key) != txn.started.Shard {
		return wire.ErrCrossShard
	}
	return nil
}

// Get returns the transaction's own buffered write of key, or the value at the snapshot.
func (txn *RemoteTxn) Get(key []byte) ([]byte, error) {
	if err := txn.checkShard(key); err != nil {
		return nil, err
	}
	if position, found := txn.written[string(key)]; found {
		if txn.writes[position].Delete {
			return nil, kv.ErrNotFound
		}
		return []byte(txn.writes[position].Value), nil
	}
	if !txn.readSeen[string(key)] {
		txn.readSeen[string(key)] = true
		txn.reads = append(txn.reads, string(key))
	}
	path := keyPath(key) + "?shard=" + strconv.Itoa(txn.started.Shard) + "&snapshot=" + strconv.FormatUint(txn.started.Snapshot, 10)
	return txn.store.do(txn.ctx, http.MethodGet, path, nil)
}

// ScanPrefix is Scan over every key that starts with prefix.
func (txn *RemoteTxn) ScanPrefix(prefix []byte, limit int) ([]kv.KV, error) {
	return txn.Scan(wire.PrefixRange(prefix), limit)
}

// Scan returns the keys of keyRange at the snapshot with this transaction's own writes applied: all of them when limit is 0,
// else the first limit (fewer only if the range has no more). It remembers the part of the range it covered, for a serializable commit.
func (txn *RemoteTxn) Scan(keyRange wire.KeyRange, limit int) ([]kv.KV, error) {
	if !keyRange.Valid() {
		return nil, wire.ErrBadRange
	}
	if err := txn.checkShard(keyRange.Start); err != nil {
		return nil, err
	}
	stored := map[string]string{}
	covered := wire.KeyRange{Start: bytes.Clone(keyRange.Start), End: bytes.Clone(keyRange.End)}
	from := keyRange.Start
	for {
		page, more, err := txn.scanPage(from, keyRange.End, limit)
		if err != nil {
			return nil, err
		}
		for _, pair := range page {
			stored[string(pair.Key)] = string(pair.Value)
			from = append(bytes.Clone(pair.Key), 0x00)
		}
		if !more || bytes.Compare(from, keyRange.End) >= 0 {
			break
		}
		covered.End = from
		if limit > 0 && len(txn.withOwnWrites(stored, covered)) >= limit {
			break
		}
		covered.End = bytes.Clone(keyRange.End)
	}
	visible := txn.withOwnWrites(stored, covered)
	keys := slices.Sorted(maps.Keys(visible))
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
		covered.End = append([]byte(keys[limit-1]), 0x00)
	}
	if !txn.store.DropCutRanges || bytes.Equal(covered.End, keyRange.End) {
		txn.ranges = append(txn.ranges, covered)
	}
	pairs := make([]kv.KV, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, kv.KV{Key: []byte(key), Value: []byte(visible[key])})
	}
	return pairs, nil
}

func (txn *RemoteTxn) pageSize(limit int) int {
	size := wire.MaxChangesPerRead
	if txn.store.ScanPage > 0 {
		size = txn.store.ScanPage
	}
	if limit > 0 {
		size = min(size, limit)
	}
	return size
}

func (txn *RemoteTxn) scanPage(from, end []byte, limit int) ([]kv.KV, bool, error) {
	path := "/txn/scan?shard=" + strconv.Itoa(txn.started.Shard) + "&snapshot=" + strconv.FormatUint(txn.started.Snapshot, 10) +
		"&start=" + url.QueryEscape(string(from)) + "&end=" + url.QueryEscape(string(end)) + "&limit=" + strconv.Itoa(txn.pageSize(limit))
	body, err := txn.store.do(txn.ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, false, err
	}
	var page wire.SnapshotPage
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, false, err
	}
	pairs := make([]kv.KV, 0, len(page.Pairs))
	for _, pair := range page.Pairs {
		key, value := pair.Key, pair.Value
		if pair.Base64 {
			if key, value, err = wire.FromBase64(key, value); err != nil {
				return nil, false, err
			}
		}
		pairs = append(pairs, kv.KV{Key: []byte(key), Value: []byte(value)})
	}
	return pairs, page.More, nil
}

func (txn *RemoteTxn) withOwnWrites(stored map[string]string, covered wire.KeyRange) map[string]string {
	visible := maps.Clone(stored)
	for _, write := range txn.writes {
		if !covered.Contains([]byte(write.Key)) {
			continue
		}
		if write.Delete {
			delete(visible, write.Key)
			continue
		}
		visible[write.Key] = write.Value
	}
	return visible
}

func (txn *RemoteTxn) buffer(write wire.CommitWrite) error {
	if err := txn.checkShard([]byte(write.Key)); err != nil {
		return err
	}
	if position, found := txn.written[write.Key]; found {
		txn.writes[position] = write
		return nil
	}
	txn.written[write.Key] = len(txn.writes)
	txn.writes = append(txn.writes, write)
	return nil
}

// Put buffers a write; nothing is sent until Commit.
func (txn *RemoteTxn) Put(key, value []byte) error {
	return txn.buffer(wire.CommitWrite{Key: string(key), Value: string(value)})
}

// Delete buffers a delete; nothing is sent until Commit.
func (txn *RemoteTxn) Delete(key []byte) error {
	return txn.buffer(wire.CommitWrite{Key: string(key), Delete: true})
}

// Commit sends the snapshot, the writes and (serializable only) the reads and scanned ranges; read-only transactions send nothing.
func (txn *RemoteTxn) Commit() (wire.CommitOutcome, error) {
	request := wire.CommitRequest{Shard: txn.started.Shard, Snapshot: txn.started.Snapshot, Isolation: txn.isolation, Writes: txn.writes}
	if txn.isolation == wire.IsolationSerializable {
		request.Reads, request.Ranges = txn.reads, txn.ranges
	}
	if len(request.Writes) == 0 {
		return wire.CommitOutcome{Committed: true}, nil
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		return wire.CommitOutcome{}, err
	}
	path := "/txn/commit"
	if len(request.Ranges) > 0 {
		path = "/txn/commit-ranged"
	}
	body, err := txn.store.do(txn.ctx, http.MethodPost, path, encoded)
	if errors.Is(err, kv.ErrNotFound) {
		return wire.CommitOutcome{}, wire.ErrRangesNotSupported
	}
	if err != nil {
		return wire.CommitOutcome{}, err
	}
	var outcome wire.CommitOutcome
	err = json.Unmarshal(body, &outcome)
	return outcome, err
}

// Ranges is the key ranges this transaction has scanned, which a serializable commit checks.
func (txn *RemoteTxn) Ranges() []wire.KeyRange { return txn.ranges }
