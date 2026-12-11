package kvraft

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"
)

const (
	maxChangesPerRead = 1000
	maxChangesWait    = time.Second
	latestPosition    = ^uint64(0)
	resyncHoldTTL     = 30 * time.Second
)

var (
	ErrFeedTrimmed = errors.New("kvraft: that position is older than the change feed keeps; resync from a snapshot")
	errFeedHole    = errors.New("kvraft: the change feed is missing an event it should hold")
)

// ChangeWrite is one key a change event wrote; Delete means the key was deleted.
// Base64 means Key and Value are base64 on the wire, because one of them is not UTF-8 text.
type ChangeWrite struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
	Base64 bool   `json:"base64,omitempty"`
}

// ChangeEvent is one committed write of a shard: a plain put or delete, or a whole transaction. Ts is its position.
type ChangeEvent struct {
	Shard  int           `json:"shard"`
	Ts     uint64        `json:"ts"`
	Txn    bool          `json:"txn,omitempty"`
	Writes []ChangeWrite `json:"writes"`
}

// ChangeBatch is one read of a shard's change feed: the events after a position, the shard clock and the oldest position kept.
type ChangeBatch struct {
	Shard  int           `json:"shard"`
	Events []ChangeEvent `json:"events"`
	Clock  uint64        `json:"clock"`
	Floor  uint64        `json:"floor"`
}

// SnapshotPair is one live key of a shard snapshot; Base64 as in ChangeWrite.
type SnapshotPair struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Base64 bool   `json:"base64,omitempty"`
}

// SnapshotPage is part of a shard's keys as they were at position At; More means ask again with after=Next (an opaque cursor).
type SnapshotPage struct {
	Shard int            `json:"shard"`
	At    uint64         `json:"at"`
	Pairs []SnapshotPair `json:"pairs"`
	Next  string         `json:"next,omitempty"`
	More  bool           `json:"more,omitempty"`
}

func (stored storedEvent) change(shard int, timestamp uint64) ChangeEvent {
	event := ChangeEvent{Shard: shard, Ts: timestamp, Txn: stored.Txn, Writes: make([]ChangeWrite, 0, len(stored.Writes))}
	for _, write := range stored.Writes {
		key, value, encoded := textOrBase64(write.Key, write.Value)
		event.Writes = append(event.Writes, ChangeWrite{Key: key, Value: value, Delete: write.Delete, Base64: encoded})
	}
	return event
}

func textOrBase64(key, value []byte) (string, string, bool) {
	if utf8.Valid(key) && utf8.Valid(value) {
		return string(key), string(value), false
	}
	return base64.StdEncoding.EncodeToString(key), base64.StdEncoding.EncodeToString(value), true
}

func fromBase64(key, value string) (string, string, error) {
	decodedKey, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return "", "", err
	}
	decodedValue, err := base64.StdEncoding.DecodeString(value)
	return string(decodedKey), string(decodedValue), err
}

func (server *Server) feedSignal() <-chan struct{} {
	server.feedMu.Lock()
	defer server.feedMu.Unlock()
	if server.feedChanged == nil {
		server.feedChanged = make(chan struct{})
	}
	return server.feedChanged
}

func (server *Server) signalFeed() {
	server.feedMu.Lock()
	defer server.feedMu.Unlock()
	if server.feedChanged != nil {
		close(server.feedChanged)
		server.feedChanged = nil
	}
}

func (server *Server) changesAfter(shard int, after uint64, limit int) (ChangeBatch, error) {
	if !server.state.serves(shard) {
		return ChangeBatch{}, ErrWrongGroup
	}
	if limit <= 0 || limit > maxChangesPerRead {
		limit = maxChangesPerRead
	}
	txnState := server.state.Txn[shard]
	batch := ChangeBatch{Shard: shard, Events: []ChangeEvent{}, Clock: txnState.Clock, Floor: txnState.FeedFloor}
	if after < txnState.FeedFloor {
		return batch, ErrFeedTrimmed
	}
	if after >= txnState.Clock {
		return batch, nil
	}
	upTo := min(txnState.Clock, after+uint64(limit))
	pairs, err := scanLimit(server.store, feedKey(shard, after+1), feedKey(shard, upTo+1), limit)
	if err != nil {
		return batch, err
	}
	if uint64(len(pairs)) != upTo-after {
		return batch, errFeedHole
	}
	for index, pair := range pairs {
		_, timestamp, err := parseFeedKey(pair.Key)
		if err != nil || timestamp != after+1+uint64(index) {
			return batch, errFeedHole
		}
		stored, err := decodeEvent(pair.Value)
		if err != nil {
			return batch, err
		}
		batch.Events = append(batch.Events, stored.change(shard, timestamp))
	}
	return batch, nil
}

func (server *Server) waitForChanges(ctx context.Context, command Command) (ChangeBatch, error) {
	deadline := time.NewTimer(min(command.Wait, maxChangesWait))
	defer deadline.Stop()
	for {
		changed := server.feedSignal()
		server.stateMu.RLock()
		batch, err := server.changesAfter(command.Shard, command.After, command.Limit)
		server.stateMu.RUnlock()
		if err != nil || len(batch.Events) > 0 {
			return batch, err
		}
		select {
		case <-changed:
		case <-deadline.C:
			return batch, nil
		case <-ctx.Done():
			return batch, ctx.Err()
		}
	}
}

func (server *Server) changesSnapshot(shard int, at uint64, after []byte, limit int) (SnapshotPage, error) {
	if !server.state.serves(shard) {
		return SnapshotPage{}, ErrWrongGroup
	}
	if limit <= 0 || limit > maxChangesPerRead {
		limit = maxChangesPerRead
	}
	txnState := server.state.Txn[shard]
	if at == latestPosition {
		at = txnState.Clock
	}
	switch {
	case at > txnState.Clock:
		return SnapshotPage{}, ErrSnapshotAhead
	case at < txnState.Watermark:
		return SnapshotPage{}, ErrSnapshotTooOld
	}
	start, end := shardRange(shard)
	if len(after) > 0 {
		start = keyVersionsEnd(shard, after)
	}
	return server.visibleRange(shard, at, start, end, limit)
}

func (server *Server) visibleRange(shard int, at uint64, start, end []byte, limit int) (SnapshotPage, error) {
	page := SnapshotPage{Shard: shard, At: at, Pairs: []SnapshotPair{}}
	var decidedKey []byte
	for {
		pairs, err := scanLimit(server.store, start, end, vacuumChunk)
		if err != nil {
			return page, err
		}
		for _, pair := range pairs {
			_, userKey, commitTs, err := parseStorageKey(pair.Key)
			if err != nil {
				return page, err
			}
			if commitTs > at || (decidedKey != nil && bytes.Equal(userKey, decidedKey)) {
				continue
			}
			decidedKey = userKey
			value, tombstone, err := decodeVersion(pair.Value)
			if err != nil {
				return page, err
			}
			if tombstone {
				continue
			}
			key, text, encoded := textOrBase64(userKey, value)
			page.Pairs = append(page.Pairs, SnapshotPair{Key: key, Value: text, Base64: encoded})
			if len(page.Pairs) == limit {
				page.Next, page.More = base64.RawURLEncoding.EncodeToString(userKey), true
				return page, nil
			}
		}
		if len(pairs) < vacuumChunk {
			return page, nil
		}
		start = append(bytes.Clone(pairs[len(pairs)-1].Key), 0x00)
	}
}

func (server *Server) readFeed(ctx context.Context, command Command) ([]byte, error) {
	if command.Operation == OperationChangesSnapshot {
		server.stateMu.RLock()
		page, err := server.changesSnapshot(command.Shard, command.Snapshot, command.Key, command.Limit)
		server.stateMu.RUnlock()
		if err != nil {
			return nil, err
		}
		return json.Marshal(page)
	}
	batch, err := server.waitForChanges(ctx, command)
	if errors.Is(err, ErrFeedTrimmed) {
		server.feedTrimmedAnswers.Add(1)
	}
	if err != nil {
		return nil, err
	}
	server.eventsSent.Add(int64(len(batch.Events)))
	server.consumers.record(command.Consumer, command.Shard, batch.Clock-min(command.After, batch.Clock))
	return json.Marshal(batch)
}
