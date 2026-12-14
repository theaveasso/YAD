package kvclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCancelledContextEndsARetryingCall(t *testing.T) {
	unavailable := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		http.Error(response, "no leader yet", http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	store := NewRemoteStore([]string{strings.TrimPrefix(unavailable.URL, "http://")})
	store.RetryFor = time.Minute

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := store.GetContext(ctx, []byte("color"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("GetContext against a cluster with no leader = %v, want the context's error", err)
	}
	if waited := time.Since(started); waited > 500*time.Millisecond {
		t.Fatalf("GetContext returned %v after the context ended; it kept retrying", waited-50*time.Millisecond)
	}
}

func TestCancelledSnapshotDoesNotWaitLongToReleaseItsHold(t *testing.T) {
	var holdGranted atomic.Bool
	cluster := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/changes/1/hold" && request.URL.RawQuery == "" && holdGranted.CompareAndSwap(false, true) {
			response.Write([]byte(`{"at":5}`))
			return
		}
		http.Error(response, "no leader yet", http.StatusServiceUnavailable)
	}))
	defer cluster.Close()
	store := NewRemoteStore([]string{strings.TrimPrefix(cluster.URL, "http://")})
	store.RetryFor = time.Minute

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, _, err := store.SnapshotShardContext(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SnapshotShardContext = %v, want the context's error", err)
	}
	if waited := time.Since(started); waited > 2*time.Second {
		t.Fatalf("a cancelled snapshot took %v to return; releasing the hold should give up within a second", waited)
	}
}
