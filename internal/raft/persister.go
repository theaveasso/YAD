package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

type Persister interface {
	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
	Save(state []byte, snapshot []byte) error
	StateSize() int
}

type MemoryPersister struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

func (persister *MemoryPersister) Copy() *MemoryPersister {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return &MemoryPersister{state: slices.Clone(persister.state), snapshot: slices.Clone(persister.snapshot)}
}

func (persister *MemoryPersister) ReadState() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.state), nil
}

func (persister *MemoryPersister) ReadSnapshot() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.snapshot), nil
}

func (persister *MemoryPersister) Save(state []byte, snapshot []byte) error {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	persister.state = slices.Clone(state)
	if snapshot != nil {
		persister.snapshot = slices.Clone(snapshot)
	}
	return nil
}

func (persister *MemoryPersister) StateSize() int {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return len(persister.state)
}

const (
	persistedFileName  = "raft-state"
	snapshotFilePrefix = "snapshot-"
)

var errSnapshotChecksum = errors.New("raft: the snapshot file does not match the checksum in the state file")

type persistedFile struct {
	State []byte
	// Snapshot is only set by the older layout, which kept the snapshot inside this file.
	Snapshot       []byte
	SnapshotNumber uint64
	SnapshotCRC    uint32
}

type FilePersister struct {
	dir string

	mu             sync.Mutex
	state          []byte
	snapshot       []byte
	snapshotNumber uint64
	snapshotCRC    uint32
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	persister := &FilePersister{dir: dir}
	data, err := os.ReadFile(filepath.Join(dir, persistedFileName))
	if errors.Is(err, os.ErrNotExist) {
		return persister, persister.removeOtherSnapshotFiles()
	}
	if err != nil {
		return nil, err
	}
	var saved persistedFile
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&saved); err != nil {
		return nil, err
	}
	persister.state = saved.State
	persister.snapshot = saved.Snapshot
	persister.snapshotNumber, persister.snapshotCRC = saved.SnapshotNumber, saved.SnapshotCRC
	if saved.SnapshotNumber > 0 {
		snapshot, err := os.ReadFile(persister.snapshotPath(saved.SnapshotNumber))
		if err != nil {
			return nil, fmt.Errorf("raft: the state file names snapshot %d: %w", saved.SnapshotNumber, err)
		}
		if crc32.ChecksumIEEE(snapshot) != saved.SnapshotCRC {
			return nil, fmt.Errorf("%w (%s)", errSnapshotChecksum, persister.snapshotPath(saved.SnapshotNumber))
		}
		persister.snapshot = snapshot
	}
	return persister, persister.removeOtherSnapshotFiles()
}

func (persister *FilePersister) snapshotPath(number uint64) string {
	return filepath.Join(persister.dir, fmt.Sprintf("%s%020d", snapshotFilePrefix, number))
}

func (persister *FilePersister) removeOtherSnapshotFiles() error {
	files, err := filepath.Glob(filepath.Join(persister.dir, snapshotFilePrefix+"*"))
	if err != nil {
		return err
	}
	current := persister.snapshotPath(persister.snapshotNumber)
	for _, file := range files {
		if persister.snapshotNumber > 0 && file == current {
			continue
		}
		if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (persister *FilePersister) ReadState() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.state), nil
}

func (persister *FilePersister) ReadSnapshot() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.snapshot), nil
}

func (persister *FilePersister) StateSize() int {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return len(persister.state)
}

// Save writes a new snapshot (if any) to its own file first, then the state file that names it, so the state file is the commit point.
func (persister *FilePersister) Save(state []byte, snapshot []byte) error {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	if snapshot == nil && persister.snapshotNumber == 0 && len(persister.snapshot) > 0 {
		snapshot = persister.snapshot
	}
	saved := persistedFile{State: state, SnapshotNumber: persister.snapshotNumber, SnapshotCRC: persister.snapshotCRC}
	if snapshot != nil {
		saved.SnapshotNumber = persister.snapshotNumber + 1
		saved.SnapshotCRC = crc32.ChecksumIEEE(snapshot)
		if err := writeFileAtomically(persister.snapshotPath(saved.SnapshotNumber), snapshot); err != nil {
			return err
		}
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(saved); err != nil {
		return err
	}
	if err := writeFileAtomically(filepath.Join(persister.dir, persistedFileName), buffer.Bytes()); err != nil {
		return err
	}
	persister.state = slices.Clone(state)
	if snapshot != nil {
		previous := persister.snapshotNumber
		persister.snapshot = slices.Clone(snapshot)
		persister.snapshotNumber, persister.snapshotCRC = saved.SnapshotNumber, saved.SnapshotCRC
		if previous > 0 {
			os.Remove(persister.snapshotPath(previous))
		}
	}
	return nil
}

func writeFileAtomically(path string, data []byte) error {
	temporaryPath := path + ".tmp"
	file, err := os.Create(temporaryPath)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return err
	}
	if directory, err := os.Open(filepath.Dir(path)); err == nil {
		directory.Sync()
		directory.Close()
	}
	return nil
}
