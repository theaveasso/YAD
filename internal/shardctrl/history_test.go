package shardctrl

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

func historyOfTwoGroups() []Config {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	configs.Join(2, servers(2))
	return configs.history
}

func TestHistoryRoundTrip(t *testing.T) {
	encoded, err := EncodeHistory(historyOfTwoGroups())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeHistory(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 3 || decoded[2].Shards != historyOfTwoGroups()[2].Shards || len(decoded[0].Groups) != 0 {
		t.Fatalf("decoded %+v", decoded)
	}
	if _, err := DecodeHistory([]byte("not a history")); err == nil {
		t.Fatal("garbage decoded as a history")
	}
	gap, _ := EncodeHistory([]Config{{Num: 0}, {Num: 2}})
	if _, err := DecodeHistory(gap); err == nil {
		t.Fatal("a history with a gap decoded")
	}
}

func TestSeededControllerServesItsHistoryAndGoesOn(t *testing.T) {
	encoded, err := EncodeHistory(historyOfTwoGroups())
	if err != nil {
		t.Fatal(err)
	}
	cluster := &controllerCluster{network: raft.NewNetwork(), peerHTTP: map[int]string{}}
	newControllerClusterSeeded(t, cluster, func(persister *raft.MemoryPersister) {
		if err := raft.SeedForFullRestore(persister, 7, 3, encoded); err != nil {
			t.Fatal(err)
		}
	})
	cluster.leader(t)
	client := NewClient(cluster.addresses)
	ctx := testContext(t)
	history, err := client.History(ctx)
	for attempt := 0; err != nil && attempt < 30; attempt++ {
		time.Sleep(100 * time.Millisecond)
		history, err = client.History(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 3 || history[2].Shards != historyOfTwoGroups()[2].Shards {
		t.Fatalf("restored history %+v", history)
	}
	if err := client.Join(ctx, 3, servers(3)); err != nil {
		t.Fatal(err)
	}
	latest, err := client.Latest(ctx)
	if err != nil || latest.Num != 3 || shardCounts(latest)[3] != 4 {
		t.Fatalf("after a join on the restored controller: %+v, %v", latest, err)
	}
}

func TestEveryReplicaReportsEachNewConfig(t *testing.T) {
	var mu sync.Mutex
	reported := map[int][]int{}
	cluster := &controllerCluster{network: raft.NewNetwork(), peerHTTP: map[int]string{}}
	cluster.onConfig = func(id int) func(Config) {
		return func(config Config) {
			mu.Lock()
			defer mu.Unlock()
			reported[id] = append(reported[id], config.Num)
		}
	}
	newControllerClusterSeeded(t, cluster, nil)
	client := NewClient(cluster.addresses)
	ctx := testContext(t)
	client.Join(ctx, 1, servers(1))
	client.Join(ctx, 2, servers(2))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := slices.Equal(reported[0], []int{1, 2}) && slices.Equal(reported[1], []int{1, 2}) && slices.Equal(reported[2], []int{1, 2})
		mu.Unlock()
		if done {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("reported configs per replica: %v, want [1 2] on each", reported)
}
