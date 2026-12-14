package kvclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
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
