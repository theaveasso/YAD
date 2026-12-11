package backup

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

type memoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	order   []string
}

func newMemoryStore() *memoryStore {
	return &memoryStore{objects: map[string][]byte{}}
}

func (store *memoryStore) Put(ctx context.Context, key string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.objects[key] = slices.Clone(data)
	store.order = append(store.order, key)
	return nil
}

func (store *memoryStore) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, exists := store.objects[key]; exists {
		return objectstore.ErrExists
	}
	store.objects[key] = slices.Clone(data)
	store.order = append(store.order, key)
	return nil
}

func (store *memoryStore) Get(ctx context.Context, key string) ([]byte, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	data, found := store.objects[key]
	if !found {
		return nil, objectstore.ErrNotFound
	}
	return slices.Clone(data), nil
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
	slices.Sort(keys)
	return keys, nil
}

func fakeInspect(data []byte) (GroupCut, error) {
	text := string(data)
	if strings.HasPrefix(text, "bad-format") {
		return GroupCut{}, errors.New("snapshot format 8, this server reads 9")
	}
	history := twoGroupHistory()
	if text == "group-1" {
		return settledCut(history, 1, 3), nil
	}
	return settledCut(history, 2, 3), nil
}

func writeTestBackup(t *testing.T, store *memoryStore, id string) Manifest {
	t.Helper()
	history, err := shardctrl.EncodeHistory(twoGroupHistory())
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := Write(context.Background(), store, Contents{
		ID:            id,
		StorageFormat: 9,
		Controller:    history,
		LatestConfig:  3,
		Groups: []GroupContents{
			{Group: 1, Data: []byte("group-1"), RaftIndex: 10, RaftTerm: 2, ConfigNum: 3},
			{Group: 2, Data: []byte("group-2"), RaftIndex: 20, RaftTerm: 3, ConfigNum: 3},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestWriteThenLoad(t *testing.T) {
	store := newMemoryStore()
	written := writeTestBackup(t, store, "test-1")
	if last := store.order[len(store.order)-1]; last != ManifestKey("test-1") {
		t.Fatalf("last object written was %s, want the manifest", last)
	}
	loaded, err := Load(context.Background(), store, "test-1", fakeInspect)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Manifest.ID != written.ID || len(loaded.History) != 4 || string(loaded.GroupData[2]) != "group-2" {
		t.Fatalf("loaded %+v", loaded.Manifest)
	}
	ids, err := List(context.Background(), store)
	if err != nil || !slices.Equal(ids, []string{"test-1"}) {
		t.Fatalf("List = %v, %v", ids, err)
	}
}

func expectRefusal(t *testing.T, store *memoryStore, id, want string) {
	t.Helper()
	_, err := Load(context.Background(), store, id, fakeInspect)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Load(%s) = %v, want an error containing %q", id, err, want)
	}
}

func TestLoadRefusesMissingManifest(t *testing.T) {
	store := newMemoryStore()
	expectRefusal(t, store, "nothing-here", "no manifest")
}

func TestLoadRefusesMissingGroupObject(t *testing.T) {
	store := newMemoryStore()
	writeTestBackup(t, store, "test-1")
	delete(store.objects, GroupKey("test-1", 2))
	expectRefusal(t, store, "test-1", "group 2")
}

func TestLoadRefusesShaMismatch(t *testing.T) {
	store := newMemoryStore()
	writeTestBackup(t, store, "test-1")
	store.objects[GroupKey("test-1", 1)] = []byte("group-X")
	expectRefusal(t, store, "test-1", "SHA-256")
}

func TestLoadRefusesWrongFormat(t *testing.T) {
	store := newMemoryStore()
	history, _ := shardctrl.EncodeHistory(twoGroupHistory())
	_, err := Write(context.Background(), store, Contents{ID: "old", StorageFormat: 9, Controller: history, LatestConfig: 3, Groups: []GroupContents{
		{Group: 1, Data: []byte("bad-format"), RaftIndex: 1, RaftTerm: 1, ConfigNum: 3},
		{Group: 2, Data: []byte("group-2"), RaftIndex: 1, RaftTerm: 1, ConfigNum: 3},
	}})
	if err != nil {
		t.Fatal(err)
	}
	expectRefusal(t, store, "old", "format 8")
}

func TestLoadRefusesMissingController(t *testing.T) {
	store := newMemoryStore()
	writeTestBackup(t, store, "test-1")
	delete(store.objects, ControllerKey("test-1"))
	expectRefusal(t, store, "test-1", "controller")
}

func TestLoadRefusesManifestWithoutController(t *testing.T) {
	store := newMemoryStore()
	_, err := Write(context.Background(), store, Contents{ID: "no-controller", StorageFormat: 9, Groups: []GroupContents{{Group: 1, Data: []byte("group-1"), RaftIndex: 1, RaftTerm: 1, ConfigNum: 3}}})
	if err == nil {
		t.Fatal("a backup without the controller's configs was written")
	}
}

func TestLoadRefusesBrokenCut(t *testing.T) {
	store := newMemoryStore()
	writeTestBackup(t, store, "test-1")
	manifest, _ := readManifest(context.Background(), store, "test-1")
	manifest.Groups = manifest.Groups[:1]
	putManifest(t, store, manifest)
	expectRefusal(t, store, "test-1", "group 2")
}

func putManifest(t *testing.T, store *memoryStore, manifest Manifest) {
	t.Helper()
	encoded, err := encodeManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	store.objects[ManifestKey(manifest.ID)] = encoded
}

func TestStartRestoreIncrementsTheGeneration(t *testing.T) {
	store := newMemoryStore()
	ctx := context.Background()
	if _, found, err := ReadCurrent(ctx, store); found || err != nil {
		t.Fatalf("no restore yet: found=%v err=%v", found, err)
	}
	first, err := StartRestore(ctx, store, "test-1", 1)
	if err != nil || first.Generation != 1 || first.Backup != "test-1" || first.ID == "" {
		t.Fatalf("first restore %+v, %v", first, err)
	}
	second, err := StartRestore(ctx, store, "test-1", 1)
	if err != nil || second.Generation != 2 || second.ID == first.ID {
		t.Fatalf("second restore %+v, %v", second, err)
	}
	current, found, err := ReadCurrent(ctx, store)
	if err != nil || !found || current.ID != second.ID {
		t.Fatalf("current = %+v, %v, %v", current, found, err)
	}
	if !strings.HasPrefix(current.Prefix(), "restores/"+second.ID+"/") {
		t.Fatalf("prefix %q", current.Prefix())
	}
	if (Restore{}).Prefix() != "" {
		t.Fatal("the original cluster has no prefix")
	}
}

func TestClaimOnce(t *testing.T) {
	store := newMemoryStore()
	ctx := context.Background()
	restore := Restore{ID: "r1", Backup: "test-1", Generation: 1}
	first, err := Claim(ctx, store, restore, "group-1", 2)
	if err != nil || !first {
		t.Fatalf("first claim = %v, %v", first, err)
	}
	second, err := Claim(ctx, store, restore, "group-1", 2)
	if err != nil || second {
		t.Fatalf("second claim = %v, %v; want already claimed", second, err)
	}
	other, err := Claim(ctx, store, restore, "group-1", 1)
	if err != nil || !other {
		t.Fatalf("another node's claim = %v, %v", other, err)
	}
}

type racingStore struct {
	*memoryStore
	listed *sync.WaitGroup
}

func (store racingStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := store.memoryStore.List(ctx, prefix)
	if prefix == generationPrefix {
		store.listed.Done()
		store.listed.Wait()
	}
	return keys, err
}

func TestConcurrentRestoresExactlyOneWins(t *testing.T) {
	var listed sync.WaitGroup
	listed.Add(2)
	store := racingStore{newMemoryStore(), &listed}
	ctx := context.Background()
	results := make(chan error, 2)
	restores := make(chan Restore, 2)
	for range 2 {
		go func() {
			restore, err := StartRestore(ctx, store, "test-1", 1)
			restores <- restore
			results <- err
		}()
	}
	failures := 0
	for range 2 {
		if err := <-results; err != nil {
			failures++
			if !strings.Contains(err.Error(), "generation 1") {
				t.Errorf("the losing restore: %v, want a message naming generation 1", err)
			}
		}
	}
	if failures != 1 {
		t.Fatalf("%d of 2 concurrent restores failed, want exactly 1", failures)
	}
	current, found, err := ReadCurrent(ctx, store)
	winner := Restore{}
	for range 2 {
		if restore := <-restores; restore.ID != "" && restore.ID == current.ID {
			winner = restore
		}
	}
	if err != nil || !found || winner.ID == "" || current.Generation != 1 {
		t.Fatalf("after the race current = %+v, %v, %v; want the winner at generation 1", current, found, err)
	}
}

func TestNextGenerationRespectsTheFloorAndEveryTakenGeneration(t *testing.T) {
	store := newMemoryStore()
	ctx := context.Background()
	if generation, _ := NextGeneration(ctx, store, 3); generation != 3 {
		t.Fatalf("empty bucket, floor 3: generation %d, want 3", generation)
	}
	first, err := StartRestore(ctx, store, "test-1", 2)
	if err != nil || first.Generation != 2 {
		t.Fatalf("restore with floor 2 = %+v, %v", first, err)
	}
	store.mu.Lock()
	delete(store.objects, currentRestoreKey)
	store.mu.Unlock()
	if generation, _ := NextGeneration(ctx, store, 1); generation != 3 {
		t.Fatalf("restore/current.json lost after generation 2: next %d, want 3", generation)
	}
}

func TestCurrentMustMatchItsGeneration(t *testing.T) {
	store := newMemoryStore()
	ctx := context.Background()
	if _, err := StartRestore(ctx, store, "test-1", 1); err != nil {
		t.Fatal(err)
	}
	forged, _ := json.Marshal(Restore{ID: "r-other", Backup: "test-2", Generation: 1})
	store.Put(ctx, currentRestoreKey, forged)
	if _, _, err := ReadCurrent(ctx, store); err == nil || !strings.Contains(err.Error(), "r-other") {
		t.Fatalf("restore/current.json names a restore that doesn't own its generation: %v", err)
	}
}
