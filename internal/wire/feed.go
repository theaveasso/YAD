package wire

import (
	"encoding/base64"
	"errors"
	"time"
	"unicode/utf8"
)

var ErrFeedTrimmed = errors.New("kvraft: that position is older than the change feed keeps; resync from a snapshot")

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

// HoldResult is the position a resync reads at; the watermark stays at or below it while the hold lasts.
type HoldResult struct {
	Shard int    `json:"shard"`
	At    uint64 `json:"at"`
}

const (
	MaxChangesPerRead = 1000
	MaxChangesWait    = time.Second
	LatestPosition    = ^uint64(0)
	ResyncHoldTTL     = 30 * time.Second
)

var ErrBadFeedRequest = errors.New("kvraft: a change-feed request needs a shard 0..11, numeric after/at/limit/wait, a consumer name of letters, digits, '-', '_' or '.', and (to hold a snapshot) an X-Client-Id")

// TextOrBase64 is how a key and value travel: as text when both are UTF-8, otherwise both base64 and the flag set.
func TextOrBase64(key, value []byte) (string, string, bool) {
	if utf8.Valid(key) && utf8.Valid(value) {
		return string(key), string(value), false
	}
	return base64.StdEncoding.EncodeToString(key), base64.StdEncoding.EncodeToString(value), true
}

// FromBase64 undoes TextOrBase64 for a pair that travelled as base64.
func FromBase64(key, value string) (string, string, error) {
	decodedKey, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return "", "", err
	}
	decodedValue, err := base64.StdEncoding.DecodeString(value)
	return string(decodedKey), string(decodedValue), err
}
