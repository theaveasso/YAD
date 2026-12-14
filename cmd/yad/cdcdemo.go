package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	demoOrders        = 12
	demoSteps         = 60
	demoEventsPrinted = 4
	demoCountEvery    = 10
)

var nextStatus = map[string]string{"new": "paid", "paid": "shipped"}

type orderView struct {
	prefix string
	output io.Writer

	mu       sync.Mutex
	statuses map[string]string
	position uint64
	applied  int
}

func newOrderView(prefix string) *orderView {
	return &orderView{prefix: prefix, statuses: map[string]string{}}
}

func (view *orderView) Reset(shard int, at uint64, pairs []kvraft.SnapshotPair) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.statuses, view.position = map[string]string{}, at
	for _, pair := range pairs {
		if strings.HasPrefix(pair.Key, view.prefix) {
			view.statuses[pair.Key] = pair.Value
		}
	}
	if view.output != nil {
		fmt.Fprintf(view.output, "consumer: snapshot of shard %d at position %d (%d orders), then following the feed\n", shard, at, len(view.statuses))
	}
	return nil
}

func (view *orderView) Apply(event kvraft.ChangeEvent) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	for _, write := range event.Writes {
		if !strings.HasPrefix(write.Key, view.prefix) {
			continue
		}
		if write.Delete {
			delete(view.statuses, write.Key)
		} else {
			view.statuses[write.Key] = write.Value
		}
	}
	view.position = event.Ts
	view.applied++
	switch {
	case view.output == nil:
	case view.applied <= demoEventsPrinted:
		fmt.Fprintln(view.output, "  "+formatEvent(event))
	case view.applied%demoCountEvery == 0:
		fmt.Fprintf(view.output, "  view at @ %d:  %s\n", event.Ts, formatCounts(countStatuses(view.statuses)))
	}
	return nil
}

func (view *orderView) snapshot() (map[string]int, uint64) {
	view.mu.Lock()
	defer view.mu.Unlock()
	return countStatuses(view.statuses), view.position
}

func countStatuses(statuses map[string]string) map[string]int {
	counts := map[string]int{}
	for _, status := range statuses {
		counts[status]++
	}
	return counts
}

func formatCounts(counts map[string]int) string {
	statuses := make([]string, 0, len(counts))
	for status := range counts {
		statuses = append(statuses, status)
	}
	slices.Sort(statuses)
	fields := make([]string, 0, len(statuses))
	for _, status := range statuses {
		fields = append(fields, status+" "+strconv.Itoa(counts[status]))
	}
	return strings.Join(fields, "  ")
}

func runOrderWriter(store *kvclient.RemoteStore, prefix string) (int, error) {
	changes := 0
	for index := range demoSteps {
		order := []byte(prefix + strconv.Itoa(rand.IntN(demoOrders)))
		if index < demoOrders {
			order = []byte(prefix + strconv.Itoa(index))
		}
		txn, err := store.Begin(order, kvraft.IsolationSnapshot)
		if err != nil {
			return changes, err
		}
		status, err := txn.Get(order)
		switch {
		case errors.Is(err, kv.ErrNotFound):
			err = txn.Put(order, []byte("new"))
		case err != nil:
			return changes, err
		case rand.IntN(6) == 0:
			err = txn.Delete(order)
		case nextStatus[string(status)] != "":
			err = txn.Put(order, []byte(nextStatus[string(status)]))
		default:
			continue
		}
		if err != nil {
			return changes, err
		}
		if outcome, err := txn.Commit(); err != nil {
			return changes, err
		} else if outcome.Committed {
			changes++
		}
	}
	return changes, nil
}

func waitForPosition(store *kvclient.RemoteStore, shard int, view *orderView, limit time.Duration) (uint64, error) {
	deadline := time.Now().Add(limit)
	for {
		_, position := view.snapshot()
		batch, err := store.Changes(shard, position, 1, 0, "")
		if err == nil && batch.Clock == position {
			return position, nil
		}
		if time.Now().After(deadline) {
			return position, fmt.Errorf("the consumer is still at %d after %v (feed clock %d, %v)", position, limit, batch.Clock, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func runCDCDemo(store *kvclient.RemoteStore, output io.Writer) error {
	tag := "{shop-" + strconv.FormatUint(rand.Uint64()%(36*36*36*36), 36) + "}"
	prefix := tag + "order-"
	shard := shardctrl.ShardOf([]byte(tag))
	view := newOrderView(prefix)
	view.output = output
	ctx, cancel := context.WithCancel(context.Background())
	followed := make(chan error, 1)
	go func() {
		followed <- store.FollowShard(ctx, shard, 0, true, "orders-by-status", view)
	}()
	changes, err := runOrderWriter(store, prefix)
	if err != nil {
		cancel()
		return err
	}
	fmt.Fprintf(output, "writer: %d committed changes to %s* (transactions: new -> paid -> shipped, some cancelled)\n", changes, prefix)
	position, err := waitForPosition(store, shard, view, 10*time.Second)
	cancel()
	if followErr := <-followed; followErr != nil && followErr != context.Canceled {
		return followErr
	}
	if err != nil {
		return err
	}
	derived, _ := view.snapshot()
	fmt.Fprintf(output, "derived view, from the stream:  %s  (position %d)\n", formatCounts(derived), position)
	at, pairs, err := store.SnapshotShard(shard)
	if err != nil {
		return err
	}
	recount := map[string]string{}
	for _, pair := range pairs {
		if strings.HasPrefix(pair.Key, prefix) {
			recount[pair.Key] = pair.Value
		}
	}
	counted := countStatuses(recount)
	verdict := "match"
	if formatCounts(counted) != formatCounts(derived) || at != position {
		verdict = "MISMATCH"
	}
	fmt.Fprintf(output, "recount from a snapshot at %d:  %s  -> %s\n", at, formatCounts(counted), verdict)
	if verdict != "match" {
		return fmt.Errorf("the view built from the stream differs from the database")
	}
	return nil
}
