package lsm

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

// DB is the LSM storage engine. It implements kv.Store.
//
//	Put/Delete ──► WAL (disk) ──► memtable (skiplist)
//	                                   │ full (MemtableBytes)
//	                                   ▼
//	                              flush ──► 000007.sst  (newest)
//	                                        000006.sst
//	                                        ...        (oldest)
//
//	Get:  memtable → newest table → ... → oldest table. First hit wins.
//	Scan: merge iterator over memtable + every table.
//
// Directory contents:
//
//	wal.log      writes not yet flushed
//	MANIFEST     live table file names, newest first, one per line
//	000001.sst   tables
type DB struct {
	mu             sync.Mutex // M1: one lock guards everything
	directory      string
	options        Options
	memtable       *Skiplist
	wal            *WAL
	tables         []*SSTable // newest first
	tableNames     []string   // same order as tables
	nextFileNumber int
	closed         bool
}

// Options tunes the engine.
type Options struct {
	MemtableBytes       int  // flush the memtable when it reaches this size
	L0CompactionTrigger int  // compact when this many tables exist (Task 11)
	SyncWrites          bool // fsync the WAL on every write
}

// DefaultOptions: 4 MiB memtable, compact at 4 tables, fsync every write.
func DefaultOptions() Options {
	return Options{MemtableBytes: 4 << 20, L0CompactionTrigger: 4, SyncWrites: true}
}

var errClosed = errors.New("lsm: database is closed")

const (
	walFileName      = "wal.log"
	manifestFileName = "MANIFEST"
)

// Open opens or creates a database in directory.
//
// Recovery: load the tables listed in MANIFEST, replay wal.log into a fresh
// memtable, and if anything was replayed, flush it to a table right away.
// Then start an empty WAL. Starting fresh means new writes are never appended
// after a torn record left by a crash.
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

// loadTables opens every table named in MANIFEST.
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

// writeManifest replaces MANIFEST atomically: write a temp file, fsync, rename.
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
	return os.Rename(temporaryPath, db.path(manifestFileName))
}

// startFreshWAL closes the current WAL (if any), deletes the file, and opens
// an empty one. Only safe once the memtable's contents are in a table.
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
	return nil
}

// flushLocked writes the memtable to a new table, records it in MANIFEST,
// starts a fresh WAL and an empty memtable. Caller holds db.mu.
//
// Order matters for crash safety: table file → MANIFEST → WAL reset. A crash
// before the MANIFEST rename leaves the data in the WAL (replayed on open);
// a crash after it leaves the data in the table. Never neither.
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
	return nil
}

// write is the shared path for Put and Delete.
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

// Put sets key to value.
func (db *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	return db.write(Entry{Key: key, Value: value, Kind: KindPut})
}

// Delete writes a tombstone for key.
func (db *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return nil // an empty key can never have been Put
	}
	return db.write(Entry{Key: key, Kind: KindDelete})
}

// Get returns the newest value for key, or kv.ErrNotFound.
//
// TODO(you) — Task 10, Step 3. The read path:
//  1. Lock db.mu (defer unlock). If db.closed → return nil, errClosed.
//  2. Memtable first: entry, ok := db.memtable.Get(key). If ok → resolve it.
//  3. Then every table, newest first (db.tables is already in that order):
//     entry, ok, err := table.Get(key). err → return it. ok → resolve it.
//  4. Nothing found anywhere → kv.ErrNotFound.
//
// "Resolve" = the FIRST hit decides the answer, even if older tables also
// have the key:
//   - Kind == KindDelete → kv.ErrNotFound (a tombstone hides older values)
//   - otherwise          → bytes.Clone(entry.Value), nil
//     (the memtable's value is shared memory: copy it on the way out)
func (db *DB) Get(key []byte) ([]byte, error) {
	_ = bytes.Clone // remove once you use bytes.Clone
	return nil, errors.New("lsm: Get TODO — your turn (Task 10, Step 3)")
}

// Scan returns live keys in [start, end), ascending.
func (db *DB) Scan(start, end []byte) ([]kv.KV, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, errClosed
	}

	sources := []Iterator{db.memtable.Iter()}
	for _, table := range db.tables {
		sources = append(sources, table.Iter())
	}
	merger := NewMergeIterator(sources)
	defer merger.Close()

	var pairs []kv.KV
	for merger.Next() {
		entry := merger.Entry()
		if bytes.Compare(entry.Key, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(entry.Key, end) >= 0 {
			break // sorted: nothing after this is in range
		}
		if entry.Kind == KindDelete {
			continue
		}
		pairs = append(pairs, kv.KV{Key: bytes.Clone(entry.Key), Value: bytes.Clone(entry.Value)})
	}
	return pairs, merger.Err()
}

// Close syncs the WAL and closes every file. The memtable is not flushed:
// its contents are already in the WAL and will be replayed on the next Open.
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

var _ kv.Store = (*DB)(nil)
