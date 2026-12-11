package linearizability

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

type lockedMap struct {
	mu     sync.Mutex
	values map[string]string
}

func (store *lockedMap) Get(key []byte) ([]byte, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	value, found := store.values[string(key)]
	if !found {
		return nil, kv.ErrNotFound
	}
	return []byte(value), nil
}

func (store *lockedMap) Put(key, value []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.values[string(key)] = string(value)
	return nil
}

func (store *lockedMap) Delete(key []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	delete(store.values, string(key))
	return nil
}

type brokenNetwork struct{}

func (brokenNetwork) Get([]byte) ([]byte, error) { return nil, errors.New("connection refused") }
func (brokenNetwork) Put([]byte, []byte) error   { return errors.New("connection refused") }
func (brokenNetwork) Delete([]byte) error        { return errors.New("connection refused") }

func runFor(duration time.Duration, clients []KVClient, workload KVWorkload, recorder *Recorder) {
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	var group sync.WaitGroup
	for clientNumber, client := range clients {
		group.Add(1)
		go func() {
			defer group.Done()
			RunKVWorkload(ctx, clientNumber, client, workload, recorder)
		}()
	}
	group.Wait()
}

func TestWorkloadOnACorrectStoreIsLinearizable(t *testing.T) {
	store := &lockedMap{values: map[string]string{}}
	recorder := NewRecorder()
	runFor(200*time.Millisecond, []KVClient{store, store, store}, KVWorkload{Keys: 3, Pause: time.Millisecond}, recorder)

	history := recorder.History()
	seen := map[string]int{}
	for _, operation := range history {
		seen[operation.Input.(KVInput).Operation]++
		if operation.Return == UnknownReturn || operation.Return < operation.Call {
			t.Fatalf("operation %+v: return time must be known and after the call", operation)
		}
	}
	if seen["put"] == 0 || seen["get"] == 0 || seen["delete"] == 0 {
		t.Fatalf("operations by kind = %v, want all of put, get, delete", seen)
	}
	if result := Check(KVModel, history, 5*time.Second); result != Ok {
		t.Fatalf("Check = %v, want ok", result)
	}
}

func TestFailedWritesMayHaveHappenedAndFailedReadsAreDropped(t *testing.T) {
	recorder := NewRecorder()
	runFor(50*time.Millisecond, []KVClient{brokenNetwork{}}, KVWorkload{Keys: 3, Pause: time.Millisecond}, recorder)

	history := recorder.History()
	if len(history) == 0 {
		t.Fatal("no writes recorded: a failed write may still have happened and must stay in the history")
	}
	for _, operation := range history {
		if operation.Input.(KVInput).Operation == "get" {
			t.Fatalf("a failed read was recorded: %+v", operation)
		}
		if operation.Return != UnknownReturn {
			t.Fatalf("failed write %+v has a return time; it must be UnknownReturn", operation)
		}
	}
}

func TestRecorderClockOnlyMovesForward(t *testing.T) {
	recorder := NewRecorder()
	first := recorder.Now()
	time.Sleep(time.Millisecond)
	if second := recorder.Now(); second <= first {
		t.Fatalf("Now went from %d to %d", first, second)
	}
}

func TestWorkloadKeysCarryThePrefix(t *testing.T) {
	recorder := NewRecorder()
	store := &lockedMap{values: map[string]string{}}
	runFor(20*time.Millisecond, []KVClient{store}, KVWorkload{Keys: 3, KeyPrefix: "run7-", Pause: time.Millisecond}, recorder)
	for _, operation := range recorder.History() {
		if key := operation.Input.(KVInput).Key; !strings.HasPrefix(key, "run7-") {
			t.Fatalf("key %q does not start with the run's prefix", key)
		}
	}
}
