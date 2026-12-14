package kvraft

import (
	"context"
	"github.com/theaveasso/YAD/internal/kvclient"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/linearizability"
)

func isolateRandomNodes(ctx context.Context, cluster *httpCluster) {
	for {
		select {
		case <-ctx.Done():
			cluster.network.Heal()
			return
		case <-time.After(time.Duration(200+rand.IntN(300)) * time.Millisecond):
		}
		if rand.IntN(2) == 0 {
			cluster.network.Heal()
			continue
		}
		victim := rand.IntN(len(cluster.peers))
		var others []int
		for _, id := range cluster.peers {
			if id != victim {
				others = append(others, id)
			}
		}
		cluster.network.Partition([]int{victim}, others)
	}
}

func runRemoteWorkload(t *testing.T, cluster *httpCluster, duration time.Duration) []linearizability.Operation {
	t.Helper()
	var addresses []string
	for _, url := range cluster.urls {
		addresses = append(addresses, strings.TrimPrefix(url, "http://"))
	}
	recorder := linearizability.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var group sync.WaitGroup
	group.Add(1)
	go func() {
		defer group.Done()
		isolateRandomNodes(ctx, cluster)
	}()
	for clientNumber := range 4 {
		shuffled := append([]string(nil), addresses...)
		rand.Shuffle(len(shuffled), func(first, second int) { shuffled[first], shuffled[second] = shuffled[second], shuffled[first] })
		store := kvclient.NewRemoteStore(shuffled)
		store.RetryFor = time.Second
		group.Add(1)
		go func() {
			defer group.Done()
			defer store.Close()
			linearizability.RunKVWorkload(ctx, clientNumber, store, linearizability.KVWorkload{Keys: 4, Pause: time.Millisecond}, recorder)
		}()
	}
	group.Wait()
	return recorder.History()
}

func TestRemoteClientsAreLinearizableUnderPartitions(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{MaxRaftStateBytes: 4000})
	history := runRemoteWorkload(t, cluster, nemesisDuration())
	unknown := 0
	for _, operation := range history {
		if operation.Return == linearizability.UnknownReturn {
			unknown++
		}
	}
	result := linearizability.Check(linearizability.KVModel, history, 20*time.Second)
	t.Logf("%d operations over HTTP (%d with unknown outcome), result %v", len(history), unknown, result)
	if len(history) < 50 {
		t.Fatalf("only %d operations finished", len(history))
	}
	if result != linearizability.Ok {
		t.Fatalf("history is %v; saved to %s", result, saveHistory(t, history, nil))
	}
}

func TestRemoteHistoryCatchesStaleLocalReads(t *testing.T) {
	for attempt := 1; attempt <= 5; attempt++ {
		cluster := newHTTPClusterWith(t, ServerOptions{unsafeLocalReads: true})
		history := runRemoteWorkload(t, cluster, 2*time.Second)
		result := linearizability.Check(linearizability.KVModel, history, 10*time.Second)
		t.Logf("attempt %d: %d operations, result %v", attempt, len(history), result)
		if result == linearizability.Illegal {
			return
		}
	}
	t.Fatal("reads served from a node's local store never produced an illegal history over HTTP")
}
