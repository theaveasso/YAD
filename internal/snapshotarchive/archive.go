// Package snapshotarchive keeps Raft snapshots in an object store such as S3,
// so a node that lost its disk can start from the newest one.
package snapshotarchive

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

const keyPrefix = "snapshots/"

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
	store ObjectStore
}

// New returns an archive backed by store.
func New(store ObjectStore) *Archive {
	return &Archive{store: store}
}

func objectKey(snapshot Snapshot) string {
	return fmt.Sprintf("%snode-%d/%020d-%d.snap", keyPrefix, snapshot.NodeID, snapshot.Index, snapshot.Term)
}

func parseObjectKey(key string) (Snapshot, bool) {
	rest, found := strings.CutPrefix(key, keyPrefix+"node-")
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
	return archive.store.Put(ctx, objectKey(snapshot), snapshot.Data)
}

// Newest finds the snapshot with the highest index (then term) from any node
// and downloads it. found is false when the archive is empty.
func (archive *Archive) Newest(ctx context.Context) (snapshot Snapshot, found bool, err error) {
	keys, err := archive.store.List(ctx, keyPrefix)
	if err != nil {
		return Snapshot{}, false, err
	}
	newestKey := ""
	for _, key := range keys {
		candidate, ok := parseObjectKey(key)
		if !ok {
			continue
		}
		if !found || candidate.Index > snapshot.Index || (candidate.Index == snapshot.Index && candidate.Term > snapshot.Term) {
			snapshot, found, newestKey = candidate, true, key
		}
	}
	if !found {
		return Snapshot{}, false, nil
	}
	snapshot.Data, err = archive.store.Get(ctx, newestKey)
	if err != nil {
		return Snapshot{}, false, err
	}
	return snapshot, true, nil
}
