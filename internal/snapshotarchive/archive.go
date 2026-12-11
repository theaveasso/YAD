// Package snapshotarchive keeps Raft snapshots in an object store such as S3.
package snapshotarchive

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
)

const (
	snapshotFolder = "snapshots/"
	initialisedKey = "initialised"
)

// ObjectStore is the part of an S3 client the archive needs.
type ObjectStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]string, error)
}

// Snapshot is one node's state machine snapshot at a Raft log index.
type Snapshot struct {
	NodeID int
	Index  int
	Term   int
	Data   []byte
}

// Archive stores and finds snapshots in an ObjectStore.
type Archive struct {
	store  ObjectStore
	prefix string
}

// New returns an archive backed by store that keeps every object under prefix (e.g. "groups/2/").
func New(store ObjectStore, prefix string) *Archive {
	return &Archive{store: store, prefix: prefix}
}

func (archive *Archive) objectKey(snapshot Snapshot) string {
	return fmt.Sprintf("%s%snode-%d/%020d-%d.snap", archive.prefix, snapshotFolder, snapshot.NodeID, snapshot.Index, snapshot.Term)
}

func (archive *Archive) parseObjectKey(key string) (Snapshot, bool) {
	rest, found := strings.CutPrefix(key, archive.prefix+snapshotFolder+"node-")
	if !found {
		return Snapshot{}, false
	}
	nodeText, fileName, found := strings.Cut(rest, "/")
	if !found {
		return Snapshot{}, false
	}
	fileName, found = strings.CutSuffix(fileName, ".snap")
	if !found {
		return Snapshot{}, false
	}
	indexText, termText, found := strings.Cut(fileName, "-")
	if !found {
		return Snapshot{}, false
	}
	nodeID, nodeErr := strconv.Atoi(nodeText)
	index, indexErr := strconv.Atoi(indexText)
	term, termErr := strconv.Atoi(termText)
	if nodeErr != nil || indexErr != nil || termErr != nil || nodeID < 0 || index < 1 || term < 1 {
		return Snapshot{}, false
	}
	return Snapshot{NodeID: nodeID, Index: index, Term: term}, true
}

// Upload stores snapshot under its node's prefix.
func (archive *Archive) Upload(ctx context.Context, snapshot Snapshot) error {
	return archive.store.Put(ctx, archive.objectKey(snapshot), snapshot.Data)
}

// Newest downloads the newest snapshot (highest index, then term) from any node that passes check.
func (archive *Archive) Newest(ctx context.Context, check func([]byte) error) (snapshot Snapshot, found bool, err error) {
	keys, err := archive.store.List(ctx, archive.prefix+snapshotFolder)
	if err != nil {
		return Snapshot{}, false, err
	}
	type candidate struct {
		snapshot Snapshot
		key      string
	}
	var candidates []candidate
	for _, key := range keys {
		if parsed, ok := archive.parseObjectKey(key); ok {
			candidates = append(candidates, candidate{snapshot: parsed, key: key})
		}
	}
	slices.SortFunc(candidates, func(left, right candidate) int {
		if left.snapshot.Index != right.snapshot.Index {
			return right.snapshot.Index - left.snapshot.Index
		}
		return right.snapshot.Term - left.snapshot.Term
	})
	for _, newest := range candidates {
		data, err := archive.store.Get(ctx, newest.key)
		if err != nil {
			return Snapshot{}, false, err
		}
		if err := check(data); err != nil {
			log.Printf("snapshot archive: skipping unreadable %s: %v", newest.key, err)
			continue
		}
		newest.snapshot.Data = data
		return newest.snapshot, true, nil
	}
	return Snapshot{}, false, nil
}

// MarkInitialised records that this cluster has committed at least one entry.
func (archive *Archive) MarkInitialised(ctx context.Context) error {
	return archive.store.Put(ctx, archive.prefix+initialisedKey, []byte("1"))
}

// Initialised reports whether MarkInitialised was ever called for this bucket.
func (archive *Archive) Initialised(ctx context.Context) (bool, error) {
	keys, err := archive.store.List(ctx, archive.prefix+initialisedKey)
	if err != nil {
		return false, err
	}
	return slices.Contains(keys, archive.prefix+initialisedKey), nil
}
