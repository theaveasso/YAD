// Package memstore is YAD's M0 engine: an in-memory kv.Store.
//
// DDIA Ch 2: the key-value model is the simplest data model; everything
// later (LSM, Raft, shards) keeps this same interface.
package memstore

import (
	"errors"
	"sync"

	"github.com/theaveasso/YAD/internal/kv"
)

var errTODO = errors.New("memstore: TODO — your turn (Task 2, Step 3)")

// Store is an in-memory kv.Store guarded by a single mutex.
type Store struct {
	mu   sync.Mutex
	data map[string][]byte
}

// New returns an empty Store.
func New() *Store {
	return &Store{data: make(map[string][]byte)}
}

// TODO(you): Get returns a COPY of the value, or kv.ErrNotFound.
func (s *Store) Get(key []byte) ([]byte, error) { return nil, errTODO }

// TODO(you): Put rejects empty keys with kv.ErrEmptyKey and stores a COPY of value.
func (s *Store) Put(key, value []byte) error { return errTODO }

// TODO(you): Delete removes key; deleting a missing key returns nil.
func (s *Store) Delete(key []byte) error { return errTODO }

// TODO(you): Scan returns keys in [start, end) ascending; end == nil means unbounded.
// Hint: collect matching keys, sort them (package "slices" or "sort"), then build []kv.KV.
func (s *Store) Scan(start, end []byte) ([]kv.KV, error) { return nil, errTODO }

// Close is a no-op for the in-memory store.
func (s *Store) Close() error { return nil }

var _ kv.Store = (*Store)(nil)
