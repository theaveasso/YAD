package snapshotarchive

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
)

type memoryStore struct {
	mu       sync.Mutex
	objects  map[string][]byte
	failPuts bool
	putCalls int
	blockPut chan struct{}
}

func newMemoryStore() *memoryStore {
	return &memoryStore{objects: map[string][]byte{}}
}

var errStoreDown = errors.New("store down")

func (store *memoryStore) Put(ctx context.Context, key string, data []byte) error {
	store.mu.Lock()
	block := store.blockPut
	store.mu.Unlock()
	if block != nil {
		<-block
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	store.putCalls++
	if store.failPuts {
		return errStoreDown
	}
	store.objects[key] = slices.Clone(data)
	return nil
}

func (store *memoryStore) Get(ctx context.Context, key string) ([]byte, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	data, found := store.objects[key]
	if !found {
		return nil, errors.New("not found")
	}
	return data, nil
}

func (store *memoryStore) List(ctx context.Context, prefix string) ([]string, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	var keys []string
	for key := range store.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func (store *memoryStore) keys() []string {
	store.mu.Lock()
	defer store.mu.Unlock()
	var keys []string
	for key := range store.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func TestObjectKey(t *testing.T) {
	if got := objectKey(Snapshot{NodeID: 2, Index: 1234, Term: 7}); got != "snapshots/node-2/00000000000000001234-7.snap" {
		t.Fatalf("objectKey = %q", got)
	}
}

func TestParseObjectKey(t *testing.T) {
	snapshot, ok := parseObjectKey("snapshots/node-2/00000000000000001234-7.snap")
	if !ok || snapshot.NodeID != 2 || snapshot.Index != 1234 || snapshot.Term != 7 {
		t.Fatalf("parseObjectKey = %+v, %v", snapshot, ok)
	}
	for _, bad := range []string{"snapshots/node-2/x-7.snap", "snapshots/node-x/1-1.snap", "snapshots/node-1/12.snap", "snapshots/node-1/1-1.txt", "other/node-1/1-1.snap", "snapshots/node-1/0-1.snap"} {
		if _, ok := parseObjectKey(bad); ok {
			t.Errorf("parseObjectKey(%q) accepted a bad name", bad)
		}
	}
}

func TestNewestAcrossNodes(t *testing.T) {
	store := newMemoryStore()
	archive := New(store)
	ctx := context.Background()
	for _, snapshot := range []Snapshot{
		{NodeID: 0, Index: 90, Term: 3, Data: []byte("node0-90")},
		{NodeID: 1, Index: 120, Term: 3, Data: []byte("node1-120")},
		{NodeID: 2, Index: 120, Term: 4, Data: []byte("node2-120-term4")},
		{NodeID: 2, Index: 100, Term: 4, Data: []byte("node2-100")},
	} {
		if err := archive.Upload(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
	}
	store.objects["snapshots/node-9/garbage"] = []byte("ignored")

	newest, found, err := archive.Newest(ctx)
	if err != nil || !found {
		t.Fatalf("Newest: found=%v err=%v", found, err)
	}
	if newest.Index != 120 || newest.Term != 4 || newest.NodeID != 2 || !bytes.Equal(newest.Data, []byte("node2-120-term4")) {
		t.Fatalf("Newest = node %d index %d term %d data %q, want node 2, 120, 4", newest.NodeID, newest.Index, newest.Term, newest.Data)
	}
}

func TestNewestInEmptyBucket(t *testing.T) {
	_, found, err := New(newMemoryStore()).Newest(context.Background())
	if err != nil || found {
		t.Fatalf("Newest on an empty bucket: found=%v err=%v, want false, nil", found, err)
	}
}
