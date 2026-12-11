package kvraft

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/gob"
	"errors"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

func readFeed(t *testing.T, server *Server, after uint64) ChangeBatch {
	t.Helper()
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	batch, err := server.changesAfter(taggedShard(), after, 100)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func TestEveryWriteAppendsOneEvent(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "1", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "x")})
	outcome := commit(t, server, txnSpec{snapshot: 2, writes: map[string]string{"a": "A", "b": ""}})
	if !outcome.Committed || outcome.CommitTs != 3 {
		t.Fatalf("commit = %+v", outcome)
	}
	batch := readFeed(t, server, 0)
	if len(batch.Events) != 3 || batch.Clock != 3 || batch.Shard != taggedShard() {
		t.Fatalf("feed = %+v, want 3 events at clock 3", batch)
	}
	first, second, third := batch.Events[0], batch.Events[1], batch.Events[2]
	if first.Ts != 1 || first.Txn || first.Writes[0] != (ChangeWrite{Key: tagged + "x", Value: "1"}) {
		t.Fatalf("event 1 = %+v", first)
	}
	if second.Ts != 2 || second.Writes[0] != (ChangeWrite{Key: tagged + "x", Delete: true}) {
		t.Fatalf("event 2 = %+v", second)
	}
	if third.Ts != 3 || !third.Txn || len(third.Writes) != 2 {
		t.Fatalf("event 3 = %+v, want one transaction event with both writes", third)
	}
	if later := readFeed(t, server, 2); len(later.Events) != 1 || later.Events[0].Ts != 3 {
		t.Fatalf("feed after 2 = %+v", later)
	}
	if none := readFeed(t, server, 3); len(none.Events) != 0 {
		t.Fatalf("feed after the clock = %+v", none)
	}
}

func TestChangesStopAtTheClock(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "applied", 0, 0)
	server.store.Put(feedKey(taggedShard(), 2), encodeEvent(false, []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("from a later log entry")}}))
	if batch := readFeed(t, server, 0); len(batch.Events) != 1 {
		t.Fatalf("feed = %+v, want only the applied event", batch)
	}
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	restored := newStandaloneBareServer()
	if restored.state, err = restoreSnapshot(restored.store, data); err != nil {
		t.Fatal(err)
	}
	if _, found := mustGetRaw(t, restored.store, feedKey(taggedShard(), 2)); found {
		t.Fatal("the snapshot carried a feed entry above the clock")
	}
	if batch := readFeed(t, restored, 0); len(batch.Events) != 1 || batch.Events[0].Writes[0].Value != "applied" {
		t.Fatalf("restored feed = %+v", batch)
	}
}

func mustGetRaw(t *testing.T, store kv.Store, key []byte) ([]byte, bool) {
	t.Helper()
	value, err := store.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return nil, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return value, true
}

func TestChangesRefuseAHoleInTheFeed(t *testing.T) {
	server := newStandaloneBareServer()
	for range 3 {
		put(server, tagged+"x", "v", 0, 0)
	}
	server.store.Delete(feedKey(taggedShard(), 2))
	server.stateMu.RLock()
	_, err := server.changesAfter(taggedShard(), 0, 100)
	server.stateMu.RUnlock()
	if !errors.Is(err, errFeedHole) {
		t.Fatalf("reading over a missing event = %v, want errFeedHole", err)
	}
}

func TestChangesBelowTheFloorAreTrimmed(t *testing.T) {
	server := newStandaloneBareServer()
	for range 3 {
		put(server, tagged+"x", "v", 0, 0)
	}
	server.state.Txn[taggedShard()].FeedFloor = 2
	server.stateMu.RLock()
	_, err := server.changesAfter(taggedShard(), 1, 100)
	server.stateMu.RUnlock()
	if !errors.Is(err, ErrFeedTrimmed) {
		t.Fatalf("reading after 1 with floor 2 = %v, want ErrFeedTrimmed", err)
	}
	if batch := readFeed(t, server, 2); len(batch.Events) != 1 || batch.Floor != 2 {
		t.Fatalf("reading at the floor = %+v", batch)
	}
}

func TestChangesLongPollWakesOnWrite(t *testing.T) {
	server := newStandaloneBareServer()
	command := Command{Operation: OperationChanges, Shard: taggedShard(), After: 0, Limit: 10, Wait: time.Second}
	started := time.Now()
	batch, err := server.waitForChanges(context.Background(), Command{Operation: OperationChanges, Shard: taggedShard(), Wait: 100 * time.Millisecond})
	if err != nil || len(batch.Events) != 0 || time.Since(started) < 100*time.Millisecond {
		t.Fatalf("empty poll = %+v, %v after %v; want empty after the wait", batch, err, time.Since(started))
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		server.stateMu.Lock()
		put(server, tagged+"x", "v", 0, 0)
		server.stateMu.Unlock()
	}()
	started = time.Now()
	batch, err = server.waitForChanges(context.Background(), command)
	if err != nil || len(batch.Events) != 1 || time.Since(started) > 500*time.Millisecond {
		t.Fatalf("poll = %+v, %v after %v; want the new event soon after the write", batch, err, time.Since(started))
	}
}

func TestSnapshotKeepsTheFeed(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "1", 0, 0)
	put(server, tagged+"y", "2", 0, 0)
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	restored := newStandaloneBareServer()
	if restored.state, err = restoreSnapshot(restored.store, data); err != nil {
		t.Fatal(err)
	}
	if batch := readFeed(t, restored, 0); len(batch.Events) != 2 {
		t.Fatalf("restored feed = %+v", batch)
	}
}

func TestSnapshotRefusesFormat8(t *testing.T) {
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(storeSnapshot{Format: 8, State: newStandaloneState()}); err != nil {
		t.Fatal(err)
	}
	if err := CheckSnapshot(buffer.Bytes()); !errors.Is(err, ErrStorageFormat) {
		t.Fatalf("an M8 snapshot (no feed) = %v, want ErrStorageFormat", err)
	}
}

func TestChangesSnapshotAtTimestamp(t *testing.T) {
	server := newStandaloneBareServer()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		put(server, tagged+key, "old-"+key, 0, 0)
	}
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "b")})
	put(server, tagged+"c", "new-c", 0, 0)
	snapshotAt := func(at uint64, after string, limit int) (SnapshotPage, error) {
		server.stateMu.RLock()
		defer server.stateMu.RUnlock()
		cursor, err := base64.RawURLEncoding.DecodeString(after)
		if err != nil {
			return SnapshotPage{}, err
		}
		return server.changesSnapshot(taggedShard(), at, cursor, limit)
	}
	collect := func(at uint64) map[string]string {
		seen, after := map[string]string{}, ""
		for {
			page, err := snapshotAt(at, after, 2)
			if err != nil {
				t.Fatal(err)
			}
			for _, pair := range page.Pairs {
				seen[pair.Key] = pair.Value
			}
			if !page.More {
				return seen
			}
			after = page.Next
		}
	}
	atFive := collect(5)
	if len(atFive) != 5 || atFive[tagged+"c"] != "old-c" {
		t.Fatalf("snapshot at 5 = %v", atFive)
	}
	now := collect(latestPosition)
	if len(now) != 4 || now[tagged+"c"] != "new-c" || now[tagged+"b"] != "" {
		t.Fatalf("snapshot now = %v", now)
	}
	if page, err := snapshotAt(latestPosition, "", 100); err != nil || page.At != 7 {
		t.Fatalf("snapshot now is at %d, %v; want the clock 7", page.At, err)
	}
	server.state.Txn[taggedShard()].Watermark = 6
	if _, err := snapshotAt(5, "", 10); !errors.Is(err, ErrSnapshotTooOld) {
		t.Fatalf("snapshot below the watermark = %v, want ErrSnapshotTooOld", err)
	}
	if _, err := snapshotAt(8, "", 10); !errors.Is(err, ErrSnapshotAhead) {
		t.Fatalf("snapshot above the clock = %v, want ErrSnapshotAhead", err)
	}
}
