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

const (
	kindPut    byte = 1
	kindDelete byte = 2
)

const headerSize = 1 + 4 + 4

type record struct {
	kind  byte
	key   []byte
	value []byte
}

type Store struct {
	mu      sync.Mutex
	path    string
	logFile *os.File
}

func Open(path string) (*Store, error) {
	logFile, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Store{path: path, logFile: logFile}, nil
}

func (s *Store) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendRecord(record{kind: kindPut, key: key, value: value})
}

func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendRecord(record{kind: kindDelete, key: key})
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	file, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var latestRecord record
	found := false
	for {
		currentRecord, err := readRecord(reader)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if bytes.Equal(currentRecord.key, key) {
			latestRecord = currentRecord
			found = true
		}
	}

	if !found || latestRecord.kind == kindDelete {
		return nil, kv.ErrNotFound
	}
	return latestRecord.value, nil
}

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

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logFile.Close()
}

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

func readRecord(reader *bufio.Reader) (record, error) {
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		return record{}, err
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
	_          = bytes.Equal
)
