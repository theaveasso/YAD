package main

import (
	"fmt"
	"io"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/metrics"
)

var readPaths = []string{"log", "readindex", "lease", "follower"}

func runReadLatencyDemo(newStore func(mode string) kv.Store, count int, output io.Writer) error {
	writer := newStore("")
	key := []byte(fmt.Sprintf("reads-demo-%d", time.Now().UnixNano()))
	if err := writer.Put(key, []byte("v")); err != nil {
		return err
	}
	fmt.Fprintf(output, "%d reads of one key per path, one after another:\n", count)
	fmt.Fprintf(output, "%-10s %8s %8s %8s\n", "path", "p50", "p90", "p99")
	for _, path := range readPaths {
		store := newStore(path)
		var latencies metrics.Histogram
		for range count {
			started := time.Now()
			if _, err := store.Get(key); err != nil {
				return fmt.Errorf("%s read: %w", path, err)
			}
			latencies.Record(time.Since(started))
		}
		store.Close()
		fmt.Fprintf(output, "%-10s %8s %8s %8s\n", path, round(latencies.Percentile(50)), round(latencies.Percentile(90)), round(latencies.Percentile(99)))
	}
	return nil
}

func round(duration time.Duration) time.Duration {
	return duration.Round(10 * time.Microsecond)
}
