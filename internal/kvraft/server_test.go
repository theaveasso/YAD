package kvraft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
)

type testCluster struct {
	t       *testing.T
	network *raft.Network
	nodes   []*raft.Node
	stores  []*memstore.Store
	servers []*Server
}

func newTestCluster(t *testing.T) *testCluster {
	t.Helper()
	cluster := &testCluster{t: t, network: raft.NewNetwork()}
	peers := []int{0, 1, 2}
	for _, id := range peers {
		applyCh := make(chan raft.ApplyMsg)
		node, err := raft.NewNode(raft.DefaultConfig(id, peers), cluster.network.TransportFor(id), raft.NewMemoryPersister(), applyCh)
		if err != nil {
			t.Fatal(err)
		}
		store := memstore.New()
		cluster.network.Register(id, node)
		cluster.nodes = append(cluster.nodes, node)
		cluster.stores = append(cluster.stores, store)
		cluster.servers = append(cluster.servers, NewServer(node, store, applyCh))
	}
	for _, node := range cluster.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.Stop()
		}
	})
	return cluster
}

func (cluster *testCluster) leader(among ...int) int {
	cluster.t.Helper()
	if len(among) == 0 {
		among = []int{0, 1, 2}
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		newestTerm, leaderID := -1, -1
		for _, id := range among {
			if term, isLeader := cluster.nodes[id].State(); isLeader && term > newestTerm {
				newestTerm, leaderID = term, id
			}
		}
		if leaderID >= 0 {
			return leaderID
		}
		time.Sleep(50 * time.Millisecond)
	}
	cluster.t.Fatalf("no leader among %v within 3s", among)
	return -1
}

func (cluster *testCluster) waitForValue(id int, key, want string) {
	cluster.t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		value, err := cluster.stores[id].Get([]byte(key))
		if want == "" && errors.Is(err, kv.ErrNotFound) {
			return
		}
		if err == nil && string(value) == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	value, err := cluster.stores[id].Get([]byte(key))
	cluster.t.Fatalf("node %d: %q = %q, %v; want %q", id, key, value, err, want)
}

func TestKVReplicated(t *testing.T) {
	cluster := newTestCluster(t)
	leader := cluster.leader()
	if err := cluster.servers[leader].Put(context.Background(), []byte("color"), []byte("blue")); err != nil {
		t.Fatalf("Put on leader: %v", err)
	}
	for id := range cluster.stores {
		cluster.waitForValue(id, "color", "blue")
	}
}

func TestKVGetLinearizable(t *testing.T) {
	cluster := newTestCluster(t)
	server := cluster.servers[cluster.leader()]
	ctx := context.Background()
	if err := server.Put(ctx, []byte("count"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := server.Put(ctx, []byte("count"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	value, err := server.Get(ctx, []byte("count"))
	if err != nil || string(value) != "2" {
		t.Fatalf("Get = %q, %v; want \"2\"", value, err)
	}
	if _, err := server.Get(ctx, []byte("missing")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(missing) err = %v, want kv.ErrNotFound", err)
	}
}

func TestKVNotLeader(t *testing.T) {
	cluster := newTestCluster(t)
	follower := (cluster.leader() + 1) % 3
	started := time.Now()
	err := cluster.servers[follower].Put(context.Background(), []byte("k"), []byte("v"))
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Put on follower err = %v, want ErrNotLeader", err)
	}
	if time.Since(started) > 100*time.Millisecond {
		t.Fatal("a follower should refuse at once, not wait for a commit")
	}
}

func TestKVDeleteReplicated(t *testing.T) {
	cluster := newTestCluster(t)
	server := cluster.servers[cluster.leader()]
	ctx := context.Background()
	if err := server.Put(ctx, []byte("temp"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := server.Delete(ctx, []byte("temp")); err != nil {
		t.Fatal(err)
	}
	for id := range cluster.stores {
		cluster.waitForValue(id, "temp", "")
	}
}

func TestPutOnMinorityLeaderFails(t *testing.T) {
	cluster := newTestCluster(t)
	oldLeader := cluster.leader()
	others := []int{(oldLeader + 1) % 3, (oldLeader + 2) % 3}
	cluster.network.Partition([]int{oldLeader}, others)

	err := cluster.servers[oldLeader].Put(context.Background(), []byte("split"), []byte("brain"))
	if err == nil {
		t.Fatal("Put on a leader cut off from the majority reported success")
	}
	if !errors.Is(err, ErrTimeout) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want ErrTimeout or ErrNotLeader", err)
	}

	newLeader := cluster.leader(others...)
	if err := cluster.servers[newLeader].Put(context.Background(), []byte("after"), []byte("ok")); err != nil {
		t.Fatalf("majority side could not commit: %v", err)
	}
	cluster.network.Heal()
	for id := range cluster.stores {
		cluster.waitForValue(id, "after", "ok")
		cluster.waitForValue(id, "split", "")
	}
}
