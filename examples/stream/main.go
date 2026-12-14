// Stream: keep a derived view in step with a shard through its change feed.
//
// The view is an in-memory copy of the stock levels, the way a cache or a search index would be kept.
// client.Follow hands it a snapshot first, then every committed change in order, so it never misses
// or reorders an update, and it ends up equal to the shard however the writes interleave with it.
package main

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/client"
	"github.com/theaveasso/YAD/local"
)

const stockPrefix = "{inventory}item/"

type stockView struct {
	mu      sync.Mutex
	stock   map[string]string
	changes int
}

func (view *stockView) Reset(snapshot client.Snapshot) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.stock = map[string]string{}
	for _, pair := range snapshot.Pairs {
		if strings.HasPrefix(pair.Key, stockPrefix) {
			view.stock[pair.Key] = string(pair.Value)
		}
	}
	return nil
}

func (view *stockView) Apply(change client.Change) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.changes++
	for _, write := range change.Writes {
		switch {
		case !strings.HasPrefix(write.Key, stockPrefix):
		case write.Deleted:
			delete(view.stock, write.Key)
		default:
			view.stock[write.Key] = string(write.Value)
		}
	}
	return nil
}

func (view *stockView) matches(shard map[string]string) (bool, int) {
	view.mu.Lock()
	defer view.mu.Unlock()
	return maps.Equal(view.stock, shard), view.changes
}

func main() {
	addresses := flag.String("addr", "", "replica addresses, comma-separated; empty starts a cluster in this process")
	flag.Parse()
	if err := run(context.Background(), *addresses); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addresses string) error {
	if addresses == "" {
		cluster, err := local.Start(ctx, local.Options{})
		if err != nil {
			return err
		}
		defer cluster.Close()
		addresses = cluster.Addresses()
	}
	db, err := client.Dial(addresses)
	if err != nil {
		return err
	}
	defer db.Close()

	view := &stockView{}
	following, stopFollowing := context.WithCancel(ctx)
	defer stopFollowing()
	followErr := make(chan error, 1)
	go func() { followErr <- db.Follow(following, "{inventory}", client.FromSnapshot, view) }()

	for step := range 40 {
		key := fmt.Sprintf("%s%d", stockPrefix, step%10)
		if step%4 == 3 {
			err = db.Delete(ctx, key)
		} else {
			err = db.Put(ctx, key, []byte(fmt.Sprint(step)))
		}
		if err != nil {
			return err
		}
	}

	pairs, err := db.Scan(ctx, stockPrefix, 100)
	if err != nil {
		return err
	}
	shard := map[string]string{}
	for _, pair := range pairs {
		shard[pair.Key] = string(pair.Value)
	}
	deadline := time.After(10 * time.Second)
	for {
		if same, changes := view.matches(shard); same {
			fmt.Printf("the view matches the shard after %d changes\n", changes)
			return nil
		}
		select {
		case err := <-followErr:
			return fmt.Errorf("following stopped: %w", err)
		case <-deadline:
			return fmt.Errorf("the view did not catch up with the shard within 10 s")
		case <-time.After(20 * time.Millisecond):
		}
	}
}
