package shardctrl

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

type controllerCluster struct {
	network    *raft.Network
	nodes      []*raft.Node
	servers    []*Server
	addresses  []string
	persisters []*raft.MemoryPersister
	handlers   []*swappableHandler
	peerHTTP   map[int]string
	onConfig   func(id int) func(Config)
}

type swappableHandler struct {
	mu      sync.Mutex
	current http.Handler
}

func (swappable *swappableHandler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	swappable.mu.Lock()
	current := swappable.current
	swappable.mu.Unlock()
	current.ServeHTTP(response, request)
}

func newControllerCluster(t *testing.T) *controllerCluster {
	t.Helper()
	cluster := &controllerCluster{network: raft.NewNetwork(), peerHTTP: map[int]string{}}
	newControllerClusterSeeded(t, cluster, nil)
	return cluster
}

func newControllerClusterSeeded(t *testing.T, cluster *controllerCluster, seed func(*raft.MemoryPersister)) {
	t.Helper()
	peers := []int{0, 1, 2}
	for _, id := range peers {
		handler := &swappableHandler{current: http.NotFoundHandler()}
		listener := httptest.NewServer(handler)
		t.Cleanup(listener.Close)
		cluster.handlers = append(cluster.handlers, handler)
		cluster.peerHTTP[id] = listener.Listener.Addr().String()
		cluster.addresses = append(cluster.addresses, cluster.peerHTTP[id])
		persister := raft.NewMemoryPersister()
		if seed != nil {
			seed(persister)
		}
		cluster.persisters = append(cluster.persisters, persister)
		cluster.nodes = append(cluster.nodes, nil)
		cluster.servers = append(cluster.servers, nil)
	}
	for _, id := range peers {
		cluster.start(t, id)
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.Stop()
		}
	})
}

func (cluster *controllerCluster) start(t *testing.T, id int) {
	t.Helper()
	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.DefaultConfig(id, []int{0, 1, 2}), cluster.network.TransportFor(id), cluster.persisters[id], applyCh)
	if err != nil {
		t.Fatal(err)
	}
	var options ServerOptions
	if cluster.onConfig != nil {
		options.OnConfig = cluster.onConfig(id)
	}
	server := NewServerWith(node, applyCh, options)
	cluster.network.Register(id, node)
	cluster.nodes[id], cluster.servers[id] = node, server
	cluster.handlers[id].mu.Lock()
	cluster.handlers[id].current = NewHTTPHandler(server, id, cluster.peerHTTP)
	cluster.handlers[id].mu.Unlock()
	node.Start()
}

func (cluster *controllerCluster) restartAll(t *testing.T) {
	t.Helper()
	for _, node := range cluster.nodes {
		node.Stop()
	}
	for id := range cluster.nodes {
		cluster.persisters[id] = cluster.persisters[id].Copy()
	}
	for id := range cluster.nodes {
		cluster.start(t, id)
	}
}

func (cluster *controllerCluster) leader(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for id, node := range cluster.nodes {
			if _, isLeader := node.State(); isLeader && cluster.network.IsConnected(id) {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no controller leader within 3s")
	return -1
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestControllerJoinThroughAnyReplica(t *testing.T) {
	cluster := newControllerCluster(t)
	follower := (cluster.leader(t) + 1) % 3
	client := NewClient([]string{cluster.addresses[follower]})
	ctx := testContext(t)
	if err := client.Join(ctx, 1, servers(1)); err != nil {
		t.Fatal(err)
	}
	full := NewClient(cluster.addresses)
	if err := full.Join(ctx, 2, servers(2)); err != nil {
		t.Fatal(err)
	}
	latest, err := full.Latest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Num != 2 || shardCounts(latest)[1] != 6 || shardCounts(latest)[2] != 6 {
		t.Fatalf("latest = %+v, want config 2 split 6/6", latest)
	}
	first, err := full.Query(ctx, 1)
	if err != nil || shardCounts(first)[1] != NumShards {
		t.Fatalf("Query(1) = %+v, %v", first, err)
	}
	if _, err := full.Query(ctx, 99); err == nil {
		t.Fatal("Query(99) found a config that was never made")
	}
}

func TestControllerSurvivesLeaderCrash(t *testing.T) {
	cluster := newControllerCluster(t)
	client := NewClient(cluster.addresses)
	ctx := testContext(t)
	if err := client.Join(ctx, 1, servers(1)); err != nil {
		t.Fatal(err)
	}
	oldLeader := cluster.leader(t)
	cluster.network.Disconnect(oldLeader)
	cluster.nodes[oldLeader].Stop()
	if err := client.Join(ctx, 2, servers(2)); err != nil {
		t.Fatal(err)
	}
	if err := client.Leave(ctx, []int{1}); err != nil {
		t.Fatal(err)
	}
	if err := client.Move(ctx, 3, 2); err != nil {
		t.Fatal(err)
	}
	latest, err := client.Latest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Num != 4 || shardCounts(latest)[2] != NumShards {
		t.Fatalf("latest = %+v, want config 4 with every shard on group 2", latest)
	}
}

func TestControllerLeaveOfLastGroupIsRejected(t *testing.T) {
	cluster := newControllerCluster(t)
	client := NewClient(cluster.addresses)
	ctx := testContext(t)
	client.Join(ctx, 1, servers(1))
	if err := client.Leave(ctx, []int{1}); err == nil {
		t.Fatal("Leave of the last group succeeded")
	}
}

func TestControllerAfterAFullRestartNeverAnswersAnOldConfig(t *testing.T) {
	cluster := newControllerCluster(t)
	client := NewClient(cluster.addresses)
	ctx := testContext(t)
	for gid := 1; gid <= 2; gid++ {
		if err := client.Join(ctx, gid, servers(gid)); err != nil {
			t.Fatal(err)
		}
	}
	before, err := client.Latest(ctx)
	if err != nil || before.Num != 2 {
		t.Fatalf("before the restart: config %d, %v; want 2", before.Num, err)
	}

	cluster.restartAll(t)
	answered := 0
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, address := range cluster.addresses {
			replicaCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			config, err := client.queryOne(replicaCtx, address, -1)
			cancel()
			if err != nil {
				continue
			}
			answered++
			if config.Num != before.Num {
				t.Fatalf("after a full restart %s answered config %d; want %d or no answer", address, config.Num, before.Num)
			}
		}
	}
	if answered == 0 {
		t.Fatal("no replica answered within 3s of the restart")
	}
	latest, err := client.Latest(ctx)
	if err != nil || latest.Num != before.Num {
		t.Fatalf("Latest after the restart = %d, %v; want %d", latest.Num, err, before.Num)
	}
}

func TestAnEmptyEntryWakesTheRequestItDisplaced(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg)
	defer close(applyCh)
	server := NewServer(nil, applyCh)
	waiter := make(chan applyResult, 1)
	server.mu.Lock()
	server.waiters[1] = waiter
	server.mu.Unlock()
	applyCh <- raft.ApplyMsg{Index: 1}
	select {
	case result := <-waiter:
		if result.requestID != 0 {
			t.Fatalf("woken with request %d, want none: a new leader's empty entry answers no request", result.requestID)
		}
	case <-time.After(time.Second):
		t.Fatal("a request whose index went to a new leader's empty entry was left waiting for its timeout instead of hearing it lost leadership")
	}
}
