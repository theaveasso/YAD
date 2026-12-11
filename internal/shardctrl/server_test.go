package shardctrl

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

type controllerCluster struct {
	network   *raft.Network
	nodes     []*raft.Node
	servers   []*Server
	addresses []string
}

func newControllerCluster(t *testing.T) *controllerCluster {
	t.Helper()
	cluster := &controllerCluster{network: raft.NewNetwork()}
	peers := []int{0, 1, 2}
	unstarted := make([]*httptest.Server, len(peers))
	peerHTTP := map[int]string{}
	for _, id := range peers {
		unstarted[id] = httptest.NewUnstartedServer(nil)
		peerHTTP[id] = unstarted[id].Listener.Addr().String()
		cluster.addresses = append(cluster.addresses, peerHTTP[id])
	}
	for _, id := range peers {
		applyCh := make(chan raft.ApplyMsg)
		node, err := raft.NewNode(raft.DefaultConfig(id, peers), cluster.network.TransportFor(id), raft.NewMemoryPersister(), applyCh)
		if err != nil {
			t.Fatal(err)
		}
		server := NewServer(node, applyCh)
		cluster.network.Register(id, node)
		cluster.nodes = append(cluster.nodes, node)
		cluster.servers = append(cluster.servers, server)
		unstarted[id].Config.Handler = NewHTTPHandler(server, id, peerHTTP)
		unstarted[id].Start()
		t.Cleanup(unstarted[id].Close)
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.Stop()
		}
	})
	return cluster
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
