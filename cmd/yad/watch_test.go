package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
)

type fakeFeed struct {
	mu      sync.Mutex
	clock   uint64
	follows []string
	events  []kvraft.ChangeEvent
}

func (feed *fakeFeed) Changes(shard int, after uint64, limit int, wait time.Duration, consumer string) (kvraft.ChangeBatch, error) {
	return kvraft.ChangeBatch{Shard: shard, Events: []kvraft.ChangeEvent{}, Clock: feed.clock}, nil
}

func (feed *fakeFeed) FollowShard(ctx context.Context, shard int, position uint64, fromSnapshot bool, consumer string, handler kvclient.FeedHandler) error {
	feed.mu.Lock()
	feed.follows = append(feed.follows, fmt.Sprintf("%d/%d/%s", shard, position, startText(fromSnapshot)))
	feed.mu.Unlock()
	if fromSnapshot {
		handler.Reset(shard, 4, []kvraft.SnapshotPair{{Key: "a", Value: "1"}})
	}
	for _, event := range feed.events {
		if event.Shard == shard {
			handler.Apply(event)
		}
	}
	<-ctx.Done()
	return nil
}

func startText(value bool) string {
	if value {
		return "snapshot"
	}
	return "position"
}

func TestFormatEvent(t *testing.T) {
	plain := kvraft.ChangeEvent{Shard: 3, Ts: 17, Writes: []kvraft.ChangeWrite{{Key: "{cdc}k", Value: "v"}}}
	if got := formatEvent(plain); got != `shard  3 @ 17  put {cdc}k = "v"` {
		t.Errorf("plain put = %q", got)
	}
	txn := kvraft.ChangeEvent{Shard: 11, Ts: 2, Txn: true, Writes: []kvraft.ChangeWrite{{Key: "a", Value: "A"}, {Key: "b", Delete: true}}}
	if got := formatEvent(txn); got != `shard 11 @ 2  txn put a = "A"; del b` {
		t.Errorf("transaction = %q", got)
	}
}

func TestParseShards(t *testing.T) {
	if shards, err := parseShards("all"); err != nil || len(shards) != 12 || shards[11] != 11 {
		t.Errorf("all = %v, %v", shards, err)
	}
	if shards, err := parseShards("3,5"); err != nil || len(shards) != 2 || shards[1] != 5 {
		t.Errorf("3,5 = %v, %v", shards, err)
	}
	for _, bad := range []string{"12", "-1", "x", ""} {
		if _, err := parseShards(bad); err == nil {
			t.Errorf("parseShards(%q) accepted it", bad)
		}
	}
}

func TestWatchStartsWhereAsked(t *testing.T) {
	for _, testCase := range []struct {
		from string
		want string
	}{
		{"now", "3/9/position"},
		{"snapshot", "3/0/snapshot"},
		{"5", "3/5/position"},
	} {
		feed := &fakeFeed{clock: 9, events: []kvraft.ChangeEvent{{Shard: 3, Ts: 10, Writes: []kvraft.ChangeWrite{{Key: "k", Value: "v"}}}}}
		var output bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := runWatch(ctx, feed, []int{3}, testCase.from, &lockedWriter{writer: &output})
		cancel()
		if err != nil {
			t.Fatalf("from %s: %v", testCase.from, err)
		}
		if len(feed.follows) != 1 || feed.follows[0] != testCase.want {
			t.Errorf("from %s: followed %v, want %s", testCase.from, feed.follows, testCase.want)
		}
		if !strings.Contains(output.String(), `shard  3 @ 10  put k = "v"`) {
			t.Errorf("from %s: output %q", testCase.from, output.String())
		}
	}
	if err := runWatch(context.Background(), &fakeFeed{}, []int{3}, "yesterday", &bytes.Buffer{}); err == nil {
		t.Error("--from yesterday was accepted")
	}
}

func TestOrderViewCountsFromTheStream(t *testing.T) {
	view := newOrderView("{shop}order-")
	view.Reset(4, 10, []kvraft.SnapshotPair{{Key: "{shop}order-1", Value: "new"}, {Key: "{shop}order-2", Value: "paid"}, {Key: "{shop}other", Value: "x"}})
	view.Apply(kvraft.ChangeEvent{Shard: 4, Ts: 11, Txn: true, Writes: []kvraft.ChangeWrite{{Key: "{shop}order-1", Value: "paid"}}})
	view.Apply(kvraft.ChangeEvent{Shard: 4, Ts: 12, Writes: []kvraft.ChangeWrite{{Key: "{shop}order-2", Delete: true}}})
	view.Apply(kvraft.ChangeEvent{Shard: 4, Ts: 13, Writes: []kvraft.ChangeWrite{{Key: "{shop}order-3", Value: "new"}}})
	counts, position := view.snapshot()
	if counts["paid"] != 1 || counts["new"] != 1 || len(counts) != 2 || position != 13 {
		t.Fatalf("counts %v at %d, want paid 1, new 1 at 13", counts, position)
	}
	if text := formatCounts(counts); text != "new 1  paid 1" {
		t.Fatalf("formatCounts = %q", text)
	}
}
