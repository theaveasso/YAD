package kvraft

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
)

type testCluster struct {
	t          *testing.T
	network    *raft.Network
	peers      []int
	options    ServerOptions
	unreliable bool
	persisters []*raft.MemoryPersister
	configure  func(config *raft.Config)
	wrap       func(raft.Transport) raft.Transport

	mu          sync.Mutex
	everStarted []*Server
	nodes       []*raft.Node
	stores      []*memstore.Store
	servers     []*Server
}

func newTestCluster(t *testing.T) *testCluster {
	return newTestClusterWith(t, 3, ServerOptions{})
}

func newTestClusterWith(t *testing.T, size int, options ServerOptions) *testCluster {
	return newTestClusterFull(t, size, options, false)
}

func newTestClusterFull(t *testing.T, size int, options ServerOptions, unreliable bool) *testCluster {
	return newTestClusterOf(t, size, options, unreliable, nil, nil)
}

func newTestClusterConfigured(t *testing.T, size int, options ServerOptions, configure func(config *raft.Config)) *testCluster {
	return newTestClusterOf(t, size, options, false, configure, nil)
}

func newTestClusterWrapped(t *testing.T, configure func(config *raft.Config), wrap func(raft.Transport) raft.Transport) *testCluster {
	return newTestClusterOf(t, 3, ServerOptions{}, false, configure, wrap)
}

func newTestClusterOf(t *testing.T, size int, options ServerOptions, unreliable bool, configure func(config *raft.Config), wrap func(raft.Transport) raft.Transport) *testCluster {
	t.Helper()
	cluster := &testCluster{
		configure:  configure,
		wrap:       wrap,
		t:          t,
		network:    raft.NewNetwork(),
		options:    options,
		unreliable: unreliable,
		persisters: make([]*raft.MemoryPersister, size),
		nodes:      make([]*raft.Node, size),
		stores:     make([]*memstore.Store, size),
		servers:    make([]*Server, size),
	}
	for id := range size {
		cluster.peers = append(cluster.peers, id)
		cluster.persisters[id] = raft.NewMemoryPersister()
	}
	for _, id := range cluster.peers {
		cluster.startServer(id)
	}
	t.Cleanup(func() {
		cluster.mu.Lock()
		defer cluster.mu.Unlock()
		for id, node := range cluster.nodes {
			node.Stop()
			cluster.servers[id].Close()
		}
	})
	return cluster
}

func (cluster *testCluster) startServer(id int) {
	applyCh := make(chan raft.ApplyMsg)
	transport := cluster.network.TransportFor(id)
	if cluster.unreliable {
		transport = raft.NewFaultyTransport(transport, raft.Unreliable, rand.Uint64())
	}
	if cluster.wrap != nil {
		transport = cluster.wrap(transport)
	}
	config := raft.DefaultConfig(id, cluster.peers)
	if cluster.configure != nil {
		cluster.configure(&config)
	}
	node, err := raft.NewNode(config, transport, cluster.persisters[id], applyCh)
	if err != nil {
		cluster.t.Fatal(err)
	}
	store := memstore.New()
	server := NewServer(node, store, applyCh, cluster.persisters[id], cluster.options)
	cluster.mu.Lock()
	cluster.nodes[id], cluster.stores[id], cluster.servers[id] = node, store, server
	cluster.everStarted = append(cluster.everStarted, server)
	cluster.mu.Unlock()
	cluster.network.Register(id, node)
	node.Start()
}

func (cluster *testCluster) crash(id int) {
	cluster.network.Disconnect(id)
	cluster.mu.Lock()
	cluster.nodes[id].Stop()
	cluster.servers[id].Close()
	cluster.mu.Unlock()
	cluster.persisters[id] = cluster.persisters[id].Copy()
}

func (cluster *testCluster) restart(id int) {
	cluster.startServer(id)
	cluster.network.Connect(id)
}

func (cluster *testCluster) currentServers() []*Server {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	return slices.Clone(cluster.servers)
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
		value, err := newestStored(cluster.stores[id], key)
		if want == "" && errors.Is(err, kv.ErrNotFound) {
			return
		}
		if err == nil && string(value) == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	value, err := newestStored(cluster.stores[id], key)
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
