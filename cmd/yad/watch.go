package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

type feedFollower interface {
	Changes(shard int, after uint64, limit int, wait time.Duration, consumer string) (kvraft.ChangeBatch, error)
	FollowShard(ctx context.Context, shard int, position uint64, fromSnapshot bool, consumer string, handler kvclient.FeedHandler) error
}

type lockedWriter struct {
	mu     sync.Mutex
	writer io.Writer
}

func (locked *lockedWriter) Write(text []byte) (int, error) {
	locked.mu.Lock()
	defer locked.mu.Unlock()
	return locked.writer.Write(text)
}

type eventPrinter struct {
	output io.Writer
}

func (printer eventPrinter) Reset(shard int, at uint64, pairs []kvraft.SnapshotPair) error {
	var lines strings.Builder
	fmt.Fprintf(&lines, "shard %2d   snapshot at %d: %d keys\n", shard, at, len(pairs))
	for _, pair := range pairs {
		fmt.Fprintf(&lines, "shard %2d     %s = %q\n", shard, pair.Key, pair.Value)
	}
	_, err := io.WriteString(printer.output, lines.String())
	return err
}

func (printer eventPrinter) Apply(event kvraft.ChangeEvent) error {
	_, err := fmt.Fprintln(printer.output, formatEvent(event))
	return err
}

func formatEvent(event kvraft.ChangeEvent) string {
	writes := make([]string, 0, len(event.Writes))
	for _, write := range event.Writes {
		if write.Delete {
			writes = append(writes, "del "+write.Key)
			continue
		}
		writes = append(writes, fmt.Sprintf("put %s = %q", write.Key, write.Value))
	}
	kind := ""
	if event.Txn {
		kind = "txn "
	}
	return fmt.Sprintf("shard %2d @ %d  %s%s", event.Shard, event.Ts, kind, strings.Join(writes, "; "))
}

func parseShards(text string) ([]int, error) {
	if text == "all" {
		shards := make([]int, shardctrl.NumShards)
		for shard := range shards {
			shards[shard] = shard
		}
		return shards, nil
	}
	var shards []int
	for _, field := range strings.Split(text, ",") {
		shard, err := strconv.Atoi(field)
		if err != nil || shard < 0 || shard >= shardctrl.NumShards {
			return nil, fmt.Errorf("--watch wants all or shard numbers 0..%d, got %q", shardctrl.NumShards-1, field)
		}
		shards = append(shards, shard)
	}
	return shards, nil
}

func runWatch(ctx context.Context, follower feedFollower, shards []int, from string, output io.Writer) error {
	position, err := strconv.ParseUint(from, 10, 64)
	if err != nil && from != "now" && from != "snapshot" {
		return fmt.Errorf("--from wants now, snapshot or a position, got %q", from)
	}
	printer := eventPrinter{output: output}
	failures := make(chan error, len(shards))
	var running sync.WaitGroup
	for _, shard := range shards {
		running.Add(1)
		go func() {
			defer running.Done()
			start := position
			if from == "now" {
				batch, err := follower.Changes(shard, math.MaxUint64, 1, 0, "")
				if err != nil {
					failures <- fmt.Errorf("shard %d: %w", shard, err)
					return
				}
				start = batch.Clock
			}
			err := follower.FollowShard(ctx, shard, start, from == "snapshot", "yad-watch", printer)
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				failures <- fmt.Errorf("shard %d: %w", shard, err)
			}
		}()
	}
	running.Wait()
	close(failures)
	return <-failures
}
