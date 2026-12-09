// Package kv defines the storage interface every YAD engine implements.
package kv

import "errors"

var (
	ErrNotFound = errors.New("kv: not found")
	ErrEmptyKey = errors.New("kv: empty key")
)

type KV struct{ Key, Value []byte }

type Store interface {
	Get(key []byte) ([]byte, error)       // Get returns the value for key, or ErrNotFound if absent or deleted.
	Put(key, value []byte) error          // Put sets key to value. Returns ErrEmptyKey if len(key) == 0.
	Delete(key []byte) error              // Delete removes key. Deleting a missing key is not an error.
	Scan(start, end []byte) ([]KV, error) // Scan returns keys in [start, end) in ascending order. A nil end means "to the last key".
	Close() error                         // Close releases resources.
}
