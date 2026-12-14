package lsm

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

type DB struct {
	mu             sync.Mutex
	directory      string
	options        Options
	memtable       *Skiplist
	wal            *WAL
	tables         []*SSTable
	tableNames     []string
	nextFileNumber int
	closed         bool
	flushes        int
	compactions    int
}

type Options struct {
	MemtableBytes       int
	L0CompactionTrigger int
	SyncWrites          bool
}

func DefaultOptions() Options {
	return Options{MemtableBytes: 4 << 20, L0CompactionTrigger: 4, SyncWrites: true}
}

var errClosed = errors.New("lsm: database is closed")

const (
	walFileName      = "wal.log"
	manifestFileName = "MANIFEST"
)

func Open(directory string, options Options) (*DB, error) {
	defaults := DefaultOptions()
	if options.MemtableBytes <= 0 {
		options.MemtableBytes = defaults.MemtableBytes
	}
	if options.L0CompactionTrigger <= 0 {
		options.L0CompactionTrigger = defaults.L0CompactionTrigger
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}

	db := &DB{directory: directory, options: options, nextFileNumber: 1}
	if err := db.loadTables(); err != nil {
		db.closeTables()
		return nil, err
	}
	if err := db.removeUnnamedFiles(); err != nil {
		db.closeTables()
		return nil, err
	}

	db.memtable = NewSkiplist(time.Now().UnixNano())
	err := ReplayWAL(db.path(walFileName), func(entry Entry) error {
		db.memtable.Set(entry)
		return nil
	})
	if err == nil && db.memtable.Len() > 0 {
		err = db.flushLocked()
	}
	if err == nil && db.wal == nil {
		err = db.startFreshWAL()
	}
	if err != nil {
		db.closeTables()
		return nil, err
	}
	return db, nil
}

func (db *DB) path(name string) string { return filepath.Join(db.directory, name) }

func (db *DB) loadTables() error {
	names, err := readManifest(db.path(manifestFileName))
	if err != nil {
		return err
	}
	for _, name := range names {
		table, err := OpenSSTable(db.path(name))
		if err != nil {
			return fmt.Errorf("lsm: open %s: %w", name, err)
		}
		db.tables = append(db.tables, table)
		db.tableNames = append(db.tableNames, name)
		var number int
		if _, err := fmt.Sscanf(name, "%06d.sst", &number); err == nil && number >= db.nextFileNumber {
			db.nextFileNumber = number + 1
		}
	}
	return nil
}

// removeUnnamedFiles deletes what a crash can leave behind: tables the manifest does not name and half-written .tmp files.
func (db *DB) removeUnnamedFiles() error {
	entries, err := os.ReadDir(db.directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		orphanTable := strings.HasSuffix(name, ".sst") && !slices.Contains(db.tableNames, name)
		if entry.IsDir() || !orphanTable && !strings.HasSuffix(name, ".tmp") {
			continue
		}
		if err := os.Remove(db.path(name)); err != nil {
			return err
		}
	}
	return nil
}

func readManifest(path string) ([]string, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var names []string
	lineScanner := bufio.NewScanner(file)
	for lineScanner.Scan() {
		if name := strings.TrimSpace(lineScanner.Text()); name != "" {
			names = append(names, name)
		}
	}
	return names, lineScanner.Err()
}

func (db *DB) writeManifest() error {
	temporaryPath := db.path(manifestFileName + ".tmp")
	contents := strings.Join(db.tableNames, "\n") + "\n"
	file, err := os.Create(temporaryPath)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteString(contents)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, db.path(manifestFileName)); err != nil {
		return err
	}
	return syncDirectory(db.directory)
}

func (db *DB) startFreshWAL() error {
	if db.wal != nil {
		if err := db.wal.Close(); err != nil {
			return err
		}
		db.wal = nil
	}
	if err := os.Remove(db.path(walFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	wal, err := OpenWAL(db.path(walFileName), db.options.SyncWrites)
	if err != nil {
		return err
	}
	db.wal = wal
	return syncDirectory(db.directory)
}

func (db *DB) flushLocked() error {
	if db.memtable.Len() > 0 {
		name := fmt.Sprintf("%06d.sst", db.nextFileNumber)
		if _, err := WriteSSTable(db.path(name), db.memtable.Iter(), db.memtable.Len()); err != nil {
			return err
		}
		table, err := OpenSSTable(db.path(name))
		if err != nil {
			return err
		}
		db.nextFileNumber++
		db.flushes++
		db.tables = append([]*SSTable{table}, db.tables...)
		db.tableNames = append([]string{name}, db.tableNames...)
		if err := db.writeManifest(); err != nil {
			return err
		}
	}
	if err := db.startFreshWAL(); err != nil {
		return err
	}
	db.memtable = NewSkiplist(time.Now().UnixNano())
	return db.maybeCompact()
}

func (db *DB) write(entry Entry) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errClosed
	}
	if err := db.wal.Append(entry); err != nil {
		return err
	}
	db.memtable.Set(entry)
	if db.memtable.SizeBytes() >= db.options.MemtableBytes {
		return db.flushLocked()
	}
	return nil
}

// WriteBatch applies puts and deletes with one WAL sync.
func (db *DB) WriteBatch(puts []kv.KV, deletes [][]byte) error {
	entries := make([]Entry, 0, len(puts)+len(deletes))
	for _, pair := range puts {
		if len(pair.Key) == 0 {
			return kv.ErrEmptyKey
		}
		entries = append(entries, Entry{Key: pair.Key, Value: pair.Value, Kind: KindPut})
	}
	for _, key := range deletes {
		if len(key) > 0 {
			entries = append(entries, Entry{Key: key, Kind: KindDelete})
		}
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errClosed
	}
	if err := db.wal.AppendBatch(entries); err != nil {
		return err
	}
	for _, entry := range entries {
		db.memtable.Set(entry)
	}
	if db.memtable.SizeBytes() >= db.options.MemtableBytes {
		return db.flushLocked()
	}
	return nil
}

func (db *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	return db.write(Entry{Key: key, Value: value, Kind: KindPut})
}

func (db *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return nil
	}
	return db.write(Entry{Key: key, Kind: KindDelete})
}

func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return nil, errClosed
	}

	entry, ok := db.memtable.Get(key)
	if ok {
		return resolve(entry)
	}

	for _, table := range db.tables {
		entry, ok, err := table.Get(key)
		if err != nil {
			return nil, err
		}
		if ok {
			return resolve(entry)
		}
	}
	return nil, kv.ErrNotFound
}

func (db *DB) Scan(start, end []byte) ([]kv.KV, error) {
	return db.scan(start, end, -1)
}

// First returns the smallest live key in [start, end); a nil end means no upper bound.
// ScanLimit is Scan that stops after limit pairs.
func (db *DB) ScanLimit(start, end []byte, limit int) ([]kv.KV, error) {
	return db.scan(start, end, limit)
}

func (db *DB) First(start, end []byte) (kv.KV, bool, error) {
	pairs, err := db.scan(start, end, 1)
	if err != nil || len(pairs) == 0 {
		return kv.KV{}, false, err
	}
	return pairs[0], true, nil
}

func (db *DB) scan(start, end []byte, limit int) ([]kv.KV, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, errClosed
	}

	sources := []Iterator{db.memtable.Seek(start)}
	for _, table := range db.tables {
		sources = append(sources, table.Seek(start))
	}
	merger := NewMergeIterator(sources)
	defer merger.Close()

	var pairs []kv.KV
	for limit < 0 || len(pairs) < limit {
		if !merger.Next() {
			break
		}
		entry := merger.Entry()
		if end != nil && bytes.Compare(entry.Key, end) >= 0 {
			break
		}
		if entry.Kind == KindDelete {
			continue
		}
		pairs = append(pairs, kv.KV{Key: bytes.Clone(entry.Key), Value: bytes.Clone(entry.Value)})
	}
	return pairs, merger.Err()
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var walErr error
	if db.wal != nil {
		walErr = db.wal.Close()
	}
	return errors.Join(walErr, db.closeTables())
}

func (db *DB) closeTables() error {
	var closeErrors []error
	for _, table := range db.tables {
		closeErrors = append(closeErrors, table.Close())
	}
	db.tables = nil
	return errors.Join(closeErrors...)
}

func resolve(entry Entry) ([]byte, error) {
	if entry.Kind == KindDelete {
		return nil, kv.ErrNotFound
	}
	return bytes.Clone(entry.Value), nil
}

var _ kv.Store = (*DB)(nil)
