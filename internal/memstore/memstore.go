package memstore

import (
	"bytes"
	"slices"
	"sync"

	"github.com/theaveasso/YAD/internal/kv"
)

type Store struct {
	mu   sync.Mutex
	data map[string][]byte
}

func New() *Store {
	return &Store{data: make(map[string][]byte)}
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.data[string(key)]
	if !ok {
		return nil, kv.ErrNotFound
	}
	return bytes.Clone(value), nil
}

func (s *Store) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[string(key)] = bytes.Clone(value)
	return nil
}

func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, string(key))
	return nil
}

func (s *Store) Scan(start, end []byte) ([]kv.KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	lo := string(start)
	hi := string(end)
	var keys []string

	for key := range s.data {
		if key < lo {
			continue
		}
		if end != nil && key >= hi {
			continue
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)

	out := make([]kv.KV, 0, len(keys))
	for _, key := range keys {
		out = append(out, kv.KV{Key: []byte(key), Value: bytes.Clone(s.data[key])})
	}
	return out, nil
}

// First returns the smallest key in [start, end); a nil end means no upper bound.
func (s *Store) First(start, end []byte) (kv.KV, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	smallest, found := "", false
	for key := range s.data {
		if key < string(start) || end != nil && key >= string(end) {
			continue
		}
		if !found || key < smallest {
			smallest, found = key, true
		}
	}
	if !found {
		return kv.KV{}, false, nil
	}
	return kv.KV{Key: []byte(smallest), Value: bytes.Clone(s.data[smallest])}, true, nil
}

func (s *Store) ScanLimit(start, end []byte, limit int) ([]kv.KV, error) {
	pairs, err := s.Scan(start, end)
	return pairs[:min(len(pairs), limit)], err
}

func (s *Store) Close() error { return nil }

var _ kv.Store = (*Store)(nil)
