package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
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

const persistedFileName = "raft-state"

type persistedFile struct {
	State    []byte
	Snapshot []byte
}

type FilePersister struct {
	dir string

	mu      sync.Mutex
	current persistedFile
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	persister := &FilePersister{dir: dir}
	data, err := os.ReadFile(filepath.Join(dir, persistedFileName))
	if errors.Is(err, os.ErrNotExist) {
		return persister, nil
	}
	if err != nil {
		return nil, err
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&persister.current); err != nil {
		return nil, err
	}
	return persister, nil
}

func (persister *FilePersister) ReadState() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.current.State), nil
}

func (persister *FilePersister) ReadSnapshot() ([]byte, error) {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return slices.Clone(persister.current.Snapshot), nil
}

func (persister *FilePersister) StateSize() int {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	return len(persister.current.State)
}

func (persister *FilePersister) Save(state []byte, snapshot []byte) error {
	persister.mu.Lock()
	defer persister.mu.Unlock()
	next := persistedFile{State: slices.Clone(state), Snapshot: persister.current.Snapshot}
	if snapshot != nil {
		next.Snapshot = slices.Clone(snapshot)
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(next); err != nil {
		return err
	}
	if err := writeFileAtomically(filepath.Join(persister.dir, persistedFileName), buffer.Bytes()); err != nil {
		return err
	}
	persister.current = next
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
