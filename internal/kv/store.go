// Package kv defines the storage interface every YAD engine implements.
package kv

import "errors"

var (
	// ErrNotFound is returned by Get when a key is absent or deleted.
	ErrNotFound = errors.New("kv: not found")
	// ErrEmptyKey is returned by Put when the key has length zero.
	ErrEmptyKey = errors.New("kv: empty key")
)

// KV is one key/value pair returned by Scan.
type KV struct{ Key, Value []byte }

// Store is a key-value store. Implementations must copy keys and values
// on the way in and on the way out, so callers may reuse their slices.
type Store interface {
	// Get returns the value for key, or ErrNotFound if absent or deleted.
	Get(key []byte) ([]byte, error)
	// Put sets key to value. Returns ErrEmptyKey if len(key) == 0.
	Put(key, value []byte) error
	// Delete removes key. Deleting a missing key is not an error.
	Delete(key []byte) error
	// Scan returns keys in [start, end) in ascending order.
	// A nil end means "to the last key".
	Scan(start, end []byte) ([]KV, error)
	// Close releases resources.
	Close() error
}
