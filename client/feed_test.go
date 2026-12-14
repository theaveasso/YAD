package client

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"
)

type mapView struct {
	mu     sync.Mutex
	pairs  map[string]string
	resets int
}

func (view *mapView) Reset(snapshot Snapshot) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.resets++
	view.pairs = map[string]string{}
	for _, pair := range snapshot.Pairs {
		view.pairs[pair.Key] = string(pair.Value)
	}
	return nil
}

func (view *mapView) Apply(change Change) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	for _, write := range change.Writes {
		if write.Deleted {
			delete(view.pairs, write.Key)
		} else {
			view.pairs[write.Key] = string(write.Value)
		}
	}
	return nil
}

func (view *mapView) copy() map[string]string {
	view.mu.Lock()
	defer view.mu.Unlock()
	return maps.Clone(view.pairs)
}

func scanAsMap(t *testing.T, client *Client, prefix string) map[string]string {
	t.Helper()
	pairs, err := client.Scan(context.Background(), prefix, 1000)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	shard := map[string]string{}
	for _, pair := range pairs {
		shard[pair.Key] = string(pair.Value)
	}
	return shard
}

func followInBackground(t *testing.T, client *Client, shardKey string, from Position, view View) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done, finished := make(chan error, 1), make(chan struct{})
	go func() {
		done <- client.Follow(ctx, shardKey, from, view)
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	return cancel, done
}

func TestSnapshotThenFollowSeesEveryLaterWrite(t *testing.T) {
	client, ctx := dial(t), context.Background()
	for _, key := range []string{"{feed}a", "{feed}b", "{feed}c"} {
		if err := client.Put(ctx, key, []byte("first "+key)); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := client.Snapshot(ctx, "{feed}")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snapshot.Pairs) < 3 {
		t.Fatalf("the snapshot has %d pairs, want at least the 3 just written", len(snapshot.Pairs))
	}
	view := &mapView{}
	if err := view.Reset(snapshot); err != nil {
		t.Fatal(err)
	}
	followInBackground(t, client, "{feed}", snapshot.Position, view)
	if err := client.Put(ctx, "{feed}d", []byte("later")); err != nil {
		t.Fatal(err)
	}
	if err := client.Put(ctx, "{feed}a", []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := client.Delete(ctx, "{feed}b"); err != nil {
		t.Fatal(err)
	}
	want := scanAsMap(t, client, "{feed}")
	deadline := time.Now().Add(5 * time.Second)
	for !maps.Equal(view.copy(), want) {
		if time.Now().After(deadline) {
			t.Fatalf("after 5 s the view is %v, want the shard %v", view.copy(), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if view.resets != 1 {
		t.Fatalf("Follow from a position reset the view %d times, want only the test's own Reset", view.resets)
	}
}

func TestFollowFromSnapshotStartsWithReset(t *testing.T) {
	client, ctx := dial(t), context.Background()
	if err := client.Put(ctx, "{fresh}key", []byte("value")); err != nil {
		t.Fatal(err)
	}
	view := &mapView{}
	followInBackground(t, client, "{fresh}", FromSnapshot, view)
	deadline := time.Now().Add(5 * time.Second)
	for view.copy()["{fresh}key"] != "value" {
		if time.Now().After(deadline) {
			t.Fatalf("after 5 s the view is %v, want the existing key from a Reset", view.copy())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type failingView struct{ mapView }

var errBoom = errors.New("boom")

func (view *failingView) Apply(change Change) error { return errBoom }

func TestViewErrorStopsFollow(t *testing.T) {
	client, ctx := dial(t), context.Background()
	snapshot, err := client.Snapshot(ctx, "{fails}")
	if err != nil {
		t.Fatal(err)
	}
	_, done := followInBackground(t, client, "{fails}", snapshot.Position, &failingView{})
	if err := client.Put(ctx, "{fails}key", []byte("value")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, errBoom) {
			t.Fatalf("Follow = %v, want the view's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Follow kept running after the view failed")
	}
}

func TestCancellingFollowReturnsTheContextError(t *testing.T) {
	client := dial(t)
	cancel, done := followInBackground(t, client, "{quiet}", FromSnapshot, &mapView{})
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Follow after cancel = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Follow did not return within 3 s of its context ending")
	}
}

type failingResetView struct{ mapView }

func (view *failingResetView) Reset(snapshot Snapshot) error { return errBoom }

func TestResetErrorStopsFollow(t *testing.T) {
	client := dial(t)
	_, done := followInBackground(t, client, "{resets}", FromSnapshot, &failingResetView{})
	select {
	case err := <-done:
		if !errors.Is(err, errBoom) {
			t.Fatalf("Follow = %v, want the view's Reset error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Follow kept running after Reset failed")
	}
}
