package kvraft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvclient"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

type mapView struct {
	mu        sync.Mutex
	values    map[int]map[string]string
	positions map[int]uint64
	resets    int
	events    int
}

func newMapView() *mapView {
	return &mapView{values: map[int]map[string]string{}, positions: map[int]uint64{}}
}

func (view *mapView) Reset(shard int, at uint64, pairs []SnapshotPair) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.values[shard] = map[string]string{}
	for _, pair := range pairs {
		view.values[shard][pair.Key] = pair.Value
	}
	view.positions[shard] = at
	view.resets++
	return nil
}

func (view *mapView) Apply(event ChangeEvent) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	if event.Ts != view.positions[event.Shard]+1 {
		return fmt.Errorf("shard %d: event %d after position %d", event.Shard, event.Ts, view.positions[event.Shard])
	}
	if view.values[event.Shard] == nil {
		view.values[event.Shard] = map[string]string{}
	}
	for _, write := range event.Writes {
		if write.Delete {
			delete(view.values[event.Shard], write.Key)
			continue
		}
		view.values[event.Shard][write.Key] = write.Value
	}
	view.positions[event.Shard] = event.Ts
	view.events++
	return nil
}

func (view *mapView) position(shard int) uint64 {
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.positions[shard]
}

func (view *mapView) value(key string) (string, bool) {
	view.mu.Lock()
	defer view.mu.Unlock()
	value, found := view.values[shardctrl.ShardOf([]byte(key))][key]
	return value, found
}

func getJSON(t *testing.T, url string, into any) int {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode == http.StatusOK && into != nil {
		if err := json.Unmarshal(body, into); err != nil {
			t.Fatalf("%s: %v in %s", url, err, body)
		}
	}
	return response.StatusCode
}

func TestChangesThroughAFollower(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	defer store.Close()
	for index := range 3 {
		if err := store.Put([]byte(tagged+"x"), []byte(strconv.Itoa(index))); err != nil {
			t.Fatal(err)
		}
	}
	var batch ChangeBatch
	url := cluster.followerURL() + "/changes/" + strconv.Itoa(taggedShard()) + "?after=1&wait=0"
	if status := getJSON(t, url, &batch); status != http.StatusOK {
		t.Fatalf("GET %s = %d", url, status)
	}
	if len(batch.Events) != 2 || batch.Events[0].Ts != 2 || batch.Events[1].Writes[0].Value != "2" || batch.Clock != 3 {
		t.Fatalf("feed through a follower = %+v", batch)
	}
}

func TestChangesBadRequests(t *testing.T) {
	cluster := newHTTPCluster(t)
	for _, path := range []string{"/changes/99", "/changes/-1", "/changes/x", "/changes/1?after=y", "/changes/1?consumer=bad%20name", "/changes/1/snapshot?at=z"} {
		if status := getJSON(t, cluster.followerURL()+path, nil); status != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", path, status)
		}
	}
}

func followAll(ctx context.Context, store *kvclient.RemoteStore, view kvclient.FeedHandler, fromSnapshot bool, failures chan<- error) *sync.WaitGroup {
	var running sync.WaitGroup
	for shard := range shardctrl.NumShards {
		running.Add(1)
		go func() {
			defer running.Done()
			err := store.FollowShard(ctx, shard, 0, fromSnapshot, "test", view)
			if err != nil && ctx.Err() == nil {
				failures <- err
			}
		}()
	}
	return &running
}

func waitCaughtUp(t *testing.T, store *kvclient.RemoteStore, view *mapView, shards []int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for _, shard := range shards {
		for {
			batch, err := store.Changes(shard, view.position(shard), 1, 0, "")
			if err == nil && batch.Clock == view.position(shard) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("shard %d: consumer at %d, feed %+v, %v", shard, view.position(shard), batch, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func expectViewMatches(t *testing.T, store *kvclient.RemoteStore, view *mapView, keys []string) {
	t.Helper()
	for _, key := range keys {
		want, err := store.Get([]byte(key))
		got, found := view.value(key)
		switch {
		case errors.Is(err, kv.ErrNotFound) && found:
			t.Errorf("%s: deleted in the database, %q in the consumer", key, got)
		case err == nil && (!found || got != string(want)):
			t.Errorf("%s: %q in the database, %q (found %v) in the consumer", key, want, got, found)
		case err != nil && !errors.Is(err, kv.ErrNotFound):
			t.Fatal(err)
		}
	}
}

func TestConsumerRebuildsTheStateFromTheFeed(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, 0, 1, 2)
	defer store.Close()
	view := newMapView()
	ctx, cancel := context.WithCancel(context.Background())
	failures := make(chan error, shardctrl.NumShards)
	running := followAll(ctx, store, view, false, failures)
	var keys []string
	for index := range 30 {
		key := "key-" + strconv.Itoa(index%10)
		keys = append(keys, key)
		var err error
		if index%7 == 6 {
			err = store.Delete([]byte(key))
		} else {
			err = store.Put([]byte(key), []byte("v"+strconv.Itoa(index)))
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	txn, err := store.Begin([]byte(tagged+"a"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	txn.Put([]byte(tagged+"a"), []byte("A"))
	txn.Put([]byte(tagged+"b"), []byte("B"))
	if outcome, err := txn.Commit(); err != nil || !outcome.Committed {
		t.Fatalf("commit = %+v, %v", outcome, err)
	}
	keys = append(keys, tagged+"a", tagged+"b")
	var shards []int
	for shard := range shardctrl.NumShards {
		shards = append(shards, shard)
	}
	waitCaughtUp(t, store, view, shards)
	cancel()
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	expectViewMatches(t, store, view, keys)
	if view.resets != 0 || view.events != 31 {
		t.Fatalf("%d resets and %d events, want 0 and 31 (30 writes, 1 transaction)", view.resets, view.events)
	}
}

func TestConsumerResyncsAfterTrim(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{VersionRetention: 200 * time.Millisecond, VacuumEvery: 100 * time.Millisecond, ChangeRetention: 300 * time.Millisecond})
	store := remoteStoreFor(cluster, 0, 1, 2)
	defer store.Close()
	key := tagged + "trimmed"
	for index := range 20 {
		if err := store.Put([]byte(key), []byte(strconv.Itoa(index))); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err := store.Changes(taggedShard(), 0, 10, 0, "")
		if errors.Is(err, ErrFeedTrimmed) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the feed was not trimmed within 10 s: %v", err)
		}
		store.Put([]byte(tagged+"other"), []byte("keep the clock moving"))
		time.Sleep(50 * time.Millisecond)
	}
	view := newMapView()
	ctx, cancel := context.WithCancel(context.Background())
	failures := make(chan error, 1)
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		if err := store.FollowShard(ctx, taggedShard(), 0, false, "", view); err != nil && ctx.Err() == nil {
			failures <- err
		}
	}()
	if err := store.Put([]byte(key), []byte("after the resync")); err != nil {
		t.Fatal(err)
	}
	waitCaughtUp(t, store, view, []int{taggedShard()})
	cancel()
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if view.resets == 0 {
		t.Fatal("the consumer started below the floor but never resynced")
	}
	expectViewMatches(t, store, view, []string{key, tagged + "other"})
}

func TestCDCMetrics(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	defer store.Close()
	store.Put([]byte(tagged+"x"), []byte("1"))
	store.Put([]byte(tagged+"x"), []byte("2"))
	if _, err := store.Changes(taggedShard(), 0, 1, 0, "dashboard"); err != nil {
		t.Fatal(err)
	}
	response, err := http.Get(cluster.leaderURL() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	for _, want := range []string{
		`yad_cdc_events_sent_total{group="1"} 1`,
		`yad_cdc_consumer_lag{group="1",consumer="dashboard",shard="` + strconv.Itoa(taggedShard()) + `"} 2`,
		`yad_cdc_feed_trimmed_total{group="1"} 0`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}

func TestBinaryKeysAndValuesSurviveTheFeedAndASnapshot(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, 0, 1, 2)
	defer store.Close()
	binaryKeys := []string{tagged + "\xff\x00a", tagged + "\xfe", tagged + "plain"}
	for index, key := range binaryKeys {
		if err := store.Put([]byte(key), []byte{0xc3, byte(index), 0x28}); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := store.Changes(taggedShard(), 0, 10, 0, "")
	if err != nil || len(batch.Events) != 3 {
		t.Fatalf("feed = %+v, %v", batch, err)
	}
	for index, event := range batch.Events {
		if write := event.Writes[0]; write.Key != binaryKeys[index] || write.Value != string([]byte{0xc3, byte(index), 0x28}) {
			t.Fatalf("event %d = %q = %q, want %q", index, write.Key, write.Value, binaryKeys[index])
		}
	}
	store.SnapshotPageSize = 1
	at, pairs, err := store.SnapshotShard(taggedShard())
	if err != nil || at != 3 || len(pairs) != 3 {
		t.Fatalf("snapshot at %d = %+v, %v; want all 3 keys at 3", at, pairs, err)
	}
	found := map[string]string{}
	for _, pair := range pairs {
		found[pair.Key] = pair.Value
	}
	for index, key := range binaryKeys {
		if found[key] != string([]byte{0xc3, byte(index), 0x28}) {
			t.Fatalf("snapshot lost or mangled %q: %q", key, found)
		}
	}
}
