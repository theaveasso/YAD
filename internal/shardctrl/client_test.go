package shardctrl

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func configServer(t *testing.T, num int) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		json.NewEncoder(response).Encode(Config{Num: num, Groups: map[int][]string{}})
	}))
	t.Cleanup(server.Close)
	return strings.TrimPrefix(server.URL, "http://")
}

func hungServer(t *testing.T) string {
	t.Helper()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		select {
		case <-request.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})
	return strings.TrimPrefix(server.URL, "http://")
}

func TestLatestDoesNotWaitForAHungReplica(t *testing.T) {
	client := NewClient([]string{hungServer(t), configServer(t, 4), configServer(t, 5)})
	started := time.Now()
	latest, err := client.Latest(context.Background())
	elapsed := time.Since(started)
	if err != nil || latest.Num != 5 {
		t.Fatalf("Latest = %d, %v; want 5", latest.Num, err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Latest took %v with one hung replica; want well under a second", elapsed)
	}
}

func TestLatestWithOnlyOneReplicaAnswering(t *testing.T) {
	client := NewClient([]string{hungServer(t), hungServer(t), configServer(t, 3)})
	started := time.Now()
	latest, err := client.Latest(context.Background())
	if err != nil || latest.Num != 3 {
		t.Fatalf("Latest = %d, %v; want 3", latest.Num, err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Latest took %v; want the per-replica timeout to bound it", elapsed)
	}
}

func TestQuerySkipsAHungReplicaQuickly(t *testing.T) {
	client := NewClient([]string{hungServer(t), configServer(t, 2)})
	started := time.Now()
	if _, err := client.Query(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Query took %v behind one hung replica", elapsed)
	}
}
