package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
)

func startCluster(t *testing.T) *Cluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cluster, err := Start(ctx, Options{})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return cluster
}

func TestStartServesAWrite(t *testing.T) {
	cluster := startCluster(t)
	directory := cluster.DataDir()
	store := kvclient.NewRemoteStore(strings.Split(cluster.Addresses(), ","))
	if err := store.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if value, err := store.Get([]byte("k")); err != nil || string(value) != "v" {
		t.Fatalf("Get = %q, %v; want v", value, err)
	}
	if err := cluster.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(directory); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the temporary data directory %s is still there after Close: %v", directory, err)
	}
}

func TestTwoClustersRunSideBySide(t *testing.T) {
	clusters := make([]*Cluster, 2)
	failures := make(chan error, 2)
	for index := range clusters {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cluster, err := Start(ctx, Options{})
			clusters[index] = cluster
			failures <- err
		}()
	}
	for range clusters {
		if err := <-failures; err != nil {
			t.Errorf("Start: %v", err)
		}
	}
	for _, cluster := range clusters {
		if cluster != nil {
			defer cluster.Close()
		}
	}
	if t.Failed() {
		return
	}
	for index, cluster := range clusters {
		store := kvclient.NewRemoteStore(strings.Split(cluster.Addresses(), ","))
		if err := store.Put([]byte("which"), []byte{byte('a' + index)}); err != nil {
			t.Fatalf("cluster %d Put: %v", index, err)
		}
	}
	for index, cluster := range clusters {
		store := kvclient.NewRemoteStore(strings.Split(cluster.Addresses(), ","))
		if value, err := store.Get([]byte("which")); err != nil || string(value) != string(rune('a'+index)) {
			t.Fatalf("cluster %d reads %q, %v; want its own %q", index, value, err, string(rune('a'+index)))
		}
	}
}

func TestCloseWithWritesInFlight(t *testing.T) {
	for range 3 {
		cluster := startCluster(t)
		store := kvclient.NewRemoteStore(strings.Split(cluster.Addresses(), ","))
		var writers sync.WaitGroup
		for writer := range 16 {
			writers.Go(func() {
				for write := range 400 {
					if store.Put([]byte(fmt.Sprintf("w%d/%d", writer, write)), []byte("v")) != nil {
						return
					}
				}
			})
		}
		time.Sleep(300 * time.Millisecond)
		if err := cluster.Close(); err != nil {
			t.Fatalf("Close with writes in flight: %v", err)
		}
		writers.Wait()
	}
}

func TestStartGivesUpOnAnErrorThatIsNotAMissingLeader(t *testing.T) {
	broken := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		http.Error(response, "disk on fire", http.StatusInternalServerError)
	}))
	defer broken.Close()
	cluster := &Cluster{addresses: []string{strings.TrimPrefix(broken.URL, "http://")}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	err := cluster.waitForLeader(ctx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitForLeader = %v, want the server's error", err)
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("waitForLeader took %v to give up on an error retrying cannot fix", waited)
	}
}

func TestMetricsCoverRaftAndStorage(t *testing.T) {
	cluster := startCluster(t)
	defer cluster.Close()
	response, err := http.Get("http://" + strings.Split(cluster.Addresses(), ",")[0] + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"yad_raft_log_entries", "yad_raft_state_bytes", "yad_raft_persist_seconds_total", "yad_lsm_memtable_bytes", "yad_lsm_tables", "yad_lsm_compactions_total"} {
		if !strings.Contains(string(body), "\n"+name) {
			t.Errorf("/metrics has no %s", name)
		}
	}
}
