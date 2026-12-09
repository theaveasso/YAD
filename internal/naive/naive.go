// Package naive is "the world's simplest database" from DDIA Chapter 3:
// every write is appended to one log file, and a read scans the whole file.
//
// Writes are fast (one append). Reads are O(n): they get slower with every
// write, forever. That pain is what indexes, and later the LSM tree, fix.
package naive

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/theaveasso/YAD/internal/kv"
)

// Record kinds stored in the log.
const (
	kindPut    byte = 1
	kindDelete byte = 2
)

// headerSize is kind (1 byte) + keyLength (4 bytes) + valueLength (4 bytes).
const headerSize = 1 + 4 + 4

// record is one decoded entry of the log.
//
// On disk: kind u8 | keyLength u32 | valueLength u32 | key | value
// (integers are little-endian).
type record struct {
	kind  byte
	key   []byte
	value []byte
}

// Store is an append-only log file.
type Store struct {
	mu      sync.Mutex
	path    string
	logFile *os.File // opened for appending
}

// Open opens (or creates) the log at path.
func Open(path string) (*Store, error) {
	logFile, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Store{path: path, logFile: logFile}, nil
}

// Put appends a put record.
func (s *Store) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendRecord(record{kind: kindPut, key: key, value: value})
}

// Delete appends a delete record (a "tombstone"). The old value stays in
// the file; the tombstone just says "ignore anything before me".
func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendRecord(record{kind: kindDelete, key: key})
}

// Get returns the latest value for key, or kv.ErrNotFound.
//
// TODO(you) — Task 4, Step 3. This is Ch 3's db_get:
//  1. Lock s.mu.
//  2. Open the file for reading: os.Open(s.path); defer Close.
//  3. Wrap it: reader := bufio.NewReader(file).
//  4. Loop: currentRecord, err := readRecord(reader)
//     - err == io.EOF → stop (end of file)
//     - other err     → return it
//     - key matches   → remember this record (later records overwrite earlier ones)
//  5. After the loop: nothing found, or the last match is a delete → kv.ErrNotFound.
//     Otherwise return a copy of the value.
func (s *Store) Get(key []byte) ([]byte, error) {
	return nil, errors.New("naive: TODO — your turn (Task 4, Step 3)")
}

// Scan replays the whole log into a map, then returns keys in [start, end).
func (s *Store) Scan(start, end []byte) ([]kv.KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	latestValues := map[string][]byte{}
	reader := bufio.NewReader(file)
	for {
		currentRecord, err := readRecord(reader)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if currentRecord.kind == kindDelete {
			delete(latestValues, string(currentRecord.key))
		} else {
			latestValues[string(currentRecord.key)] = currentRecord.value
		}
	}

	var matchingKeys []string
	for key := range latestValues {
		if key >= string(start) && (end == nil || key < string(end)) {
			matchingKeys = append(matchingKeys, key)
		}
	}
	slices.Sort(matchingKeys)

	pairs := make([]kv.KV, 0, len(matchingKeys))
	for _, key := range matchingKeys {
		pairs = append(pairs, kv.KV{Key: []byte(key), Value: latestValues[key]})
	}
	return pairs, nil
}

// Close closes the log file.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logFile.Close()
}

// appendRecord encodes one record and appends it in a single write.
func (s *Store) appendRecord(entry record) error {
	encoded := make([]byte, headerSize, headerSize+len(entry.key)+len(entry.value))
	encoded[0] = entry.kind
	binary.LittleEndian.PutUint32(encoded[1:5], uint32(len(entry.key)))
	binary.LittleEndian.PutUint32(encoded[5:9], uint32(len(entry.value)))
	encoded = append(encoded, entry.key...)
	encoded = append(encoded, entry.value...)
	_, err := s.logFile.Write(encoded)
	return err
}

// readRecord decodes the next record. It returns io.EOF only at a clean
// record boundary; a half-written record returns io.ErrUnexpectedEOF.
// The returned key and value are fresh slices, safe to keep.
func readRecord(reader *bufio.Reader) (record, error) {
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		return record{}, err // io.EOF if the file ended exactly here
	}
	keyLength := binary.LittleEndian.Uint32(header[1:5])
	valueLength := binary.LittleEndian.Uint32(header[5:9])

	body := make([]byte, keyLength+valueLength)
	if _, err := io.ReadFull(reader, body); err != nil {
		return record{}, fmt.Errorf("naive: truncated record: %w", io.ErrUnexpectedEOF)
	}
	return record{
		kind:  header[0],
		key:   body[:keyLength],
		value: body[keyLength:],
	}, nil
}

var (
	_ kv.Store = (*Store)(nil)
	_          = bytes.Equal // you'll want bytes.Equal in Get
)
