package snapshotarchive

import (
	"context"
	"strings"
	"testing"
	"time"
)

func waitFor(t *testing.T, condition func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func metricsText(uploader *Uploader) string {
	var builder strings.Builder
	uploader.WritePrometheus(&builder)
	return builder.String()
}

func startUploader(t *testing.T, store *memoryStore, nodeID int) *Uploader {
	t.Helper()
	uploader := NewUploader(New(store, ""), nodeID)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go uploader.Run(ctx)
	return uploader
}

func TestUploaderUploadsOfferedSnapshot(t *testing.T) {
	store := newMemoryStore()
	uploader := startUploader(t, store, 1)
	uploader.Offer(42, 3, []byte("data"))
	waitFor(t, func() bool { return len(store.keys()) == 1 }, "one object")
	if got := store.keys()[0]; got != "snapshots/node-1/00000000000000000042-3.snap" {
		t.Fatalf("uploaded %q", got)
	}
	waitFor(t, func() bool {
		return strings.Contains(metricsText(uploader), `yad_snapshot_uploads_total{outcome="ok"} 1`)
	}, "ok counter")
}

func TestUploaderCountsFailuresAndRetriesWithNextSnapshot(t *testing.T) {
	store := newMemoryStore()
	store.failPuts = true
	uploader := startUploader(t, store, 1)
	uploader.Offer(10, 1, []byte("first"))
	waitFor(t, func() bool {
		return strings.Contains(metricsText(uploader), `yad_snapshot_uploads_total{outcome="error"} 1`)
	}, "error counter")

	store.mu.Lock()
	store.failPuts = false
	store.mu.Unlock()
	uploader.Offer(20, 1, []byte("second"))
	waitFor(t, func() bool { return len(store.keys()) == 1 }, "the next snapshot uploaded")
	if got := store.keys()[0]; !strings.HasSuffix(got, "00000000000000000020-1.snap") {
		t.Fatalf("uploaded %q, want index 20", got)
	}
}

func TestUploaderKeepsOnlyNewestPending(t *testing.T) {
	store := newMemoryStore()
	store.blockPut = make(chan struct{})
	uploader := startUploader(t, store, 1)

	uploader.Offer(1, 1, []byte("in flight"))
	time.Sleep(20 * time.Millisecond)
	uploader.Offer(2, 1, []byte("replaced"))
	uploader.Offer(3, 1, []byte("newest"))
	close(store.blockPut)

	waitFor(t, func() bool { return len(store.keys()) == 2 }, "two uploads")
	time.Sleep(50 * time.Millisecond)
	keys := store.keys()
	if len(keys) != 2 || !strings.HasSuffix(keys[0], "00000000000000000001-1.snap") || !strings.HasSuffix(keys[1], "00000000000000000003-1.snap") {
		t.Fatalf("uploaded %v, want index 1 (in flight) and 3 (newest), not 2", keys)
	}
}

func TestRestoredIndexMetric(t *testing.T) {
	uploader := NewUploader(New(newMemoryStore(), ""), 1)
	if !strings.Contains(metricsText(uploader), "yad_snapshot_restored_index 0\n") {
		t.Fatalf("metrics before a restore:\n%s", metricsText(uploader))
	}
	uploader.SetRestoredIndex(77)
	if !strings.Contains(metricsText(uploader), "yad_snapshot_restored_index 77\n") {
		t.Fatalf("metrics after a restore:\n%s", metricsText(uploader))
	}
}
