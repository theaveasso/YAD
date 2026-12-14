package kvraft

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const replicasPerGroup = 3

type shardedGroup struct {
	gid        int
	network    *raft.Network
	persisters []*raft.MemoryPersister
	addresses  []string
	peerHTTP   map[int]string

	mu       sync.Mutex
	nodes    []*raft.Node
	servers  []*Server
	stores   []*memstore.Store
	handlers []http.Handler
}

type shardedCluster struct {
	t                   *testing.T
	controllerAddresses []string
	controller          *shardctrl.Client
	options             ServerOptions
	unreliable          bool
	keepStores          bool

	mu     sync.Mutex
	groups map[int]*shardedGroup
	faults sync.Mutex
}

func startControllers(t *testing.T) []string {
	t.Helper()
	network := raft.NewNetwork()
	peers := []int{0, 1, 2}
	peerHTTP := map[int]string{}
	unstarted := make([]*httptest.Server, len(peers))
	var addresses []string
	for _, id := range peers {
		unstarted[id] = httptest.NewUnstartedServer(nil)
		peerHTTP[id] = unstarted[id].Listener.Addr().String()
		addresses = append(addresses, peerHTTP[id])
	}
	for _, id := range peers {
		applyCh := make(chan raft.ApplyMsg)
		node, err := raft.NewNode(raft.DefaultConfig(id, peers), network.TransportFor(id), raft.NewMemoryPersister(), applyCh)
		if err != nil {
			t.Fatal(err)
		}
		controller := shardctrl.NewServer(node, applyCh)
		network.Register(id, node)
		unstarted[id].Config.Handler = shardctrl.NewHTTPHandler(controller, id, peerHTTP)
		unstarted[id].Start()
		node.Start()
		t.Cleanup(func() {
			node.Stop()
			unstarted[id].Close()
		})
	}
	return addresses
}

func newShardedCluster(t *testing.T, options ServerOptions) *shardedCluster {
	t.Helper()
	cluster := &shardedCluster{t: t, options: options, groups: map[int]*shardedGroup{}}
	cluster.controllerAddresses = startControllers(t)
	cluster.controller = shardctrl.NewClient(cluster.controllerAddresses)
	return cluster
}

func (cluster *shardedCluster) addGroup(gid int) *shardedGroup {
	cluster.t.Helper()
	group := &shardedGroup{
		gid:        gid,
		network:    raft.NewNetwork(),
		peerHTTP:   map[int]string{},
		persisters: make([]*raft.MemoryPersister, replicasPerGroup),
		nodes:      make([]*raft.Node, replicasPerGroup),
		servers:    make([]*Server, replicasPerGroup),
		stores:     make([]*memstore.Store, replicasPerGroup),
		handlers:   make([]http.Handler, replicasPerGroup),
	}
	for id := range replicasPerGroup {
		group.persisters[id] = raft.NewMemoryPersister()
		httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			group.mu.Lock()
			handler := group.handlers[id]
			group.mu.Unlock()
			if handler == nil {
				panic(http.ErrAbortHandler)
			}
			handler.ServeHTTP(response, request)
		}))
		group.peerHTTP[id] = httpServer.Listener.Addr().String()
		group.addresses = append(group.addresses, group.peerHTTP[id])
		httpServer.Start()
		cluster.t.Cleanup(httpServer.Close)
	}
	cluster.mu.Lock()
	cluster.groups[gid] = group
	cluster.mu.Unlock()
	for id := range replicasPerGroup {
		cluster.start(group, id)
	}
	cluster.t.Cleanup(func() {
		group.mu.Lock()
		defer group.mu.Unlock()
		for id := range replicasPerGroup {
			group.nodes[id].Stop()
			group.servers[id].Close()
		}
	})
	return group
}

func (cluster *shardedCluster) start(group *shardedGroup, id int) {
	peers := []int{0, 1, 2}
	applyCh := make(chan raft.ApplyMsg)
	transport := group.network.TransportFor(id)
	if cluster.unreliable {
		transport = raft.NewFaultyTransport(transport, raft.Unreliable, rand.Uint64())
	}
	node, err := raft.NewNode(raft.DefaultConfig(id, peers), transport, group.persisters[id], applyCh)
	if err != nil {
		cluster.t.Fatal(err)
	}
	options := cluster.options
	options.Group = group.gid
	options.Controller = shardctrl.NewClient(cluster.controllerAddresses)
	options.GroupServers = group.addresses
	if options.InternalToken == "" {
		options.InternalToken = testInternalToken
	}
	if options.ShardTransport == nil {
		options.ShardTransport = httpForTest.newShardTransport(options.InternalToken)
	}
	store := memstore.New()
	if cluster.keepStores && group.stores[id] != nil {
		store = group.stores[id]
	}
	server := NewServer(node, store, applyCh, group.persisters[id], options)
	handler := httpForTest.newHandler(server, id, group.peerHTTP)
	group.mu.Lock()
	group.nodes[id], group.servers[id], group.stores[id], group.handlers[id] = node, server, store, handler
	group.mu.Unlock()
	group.network.Register(id, node)
	node.Start()
}

func (cluster *shardedCluster) crash(group *shardedGroup, id int) {
	cluster.faults.Lock()
	defer cluster.faults.Unlock()
	if group.isCrashed(id) {
		return
	}
	group.network.Disconnect(id)
	group.mu.Lock()
	group.handlers[id] = nil
	group.nodes[id].Stop()
	group.servers[id].Close()
	group.mu.Unlock()
	group.persisters[id] = group.persisters[id].Copy()
}

func (cluster *shardedCluster) restart(group *shardedGroup, id int) {
	cluster.faults.Lock()
	defer cluster.faults.Unlock()
	if !group.isCrashed(id) {
		return
	}
	cluster.start(group, id)
	group.network.Connect(id)
}

func (group *shardedGroup) hang(t *testing.T, id int, matches func(*http.Request) bool) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	group.mu.Lock()
	defer group.mu.Unlock()
	inner := group.handlers[id]
	group.handlers[id] = http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if matches(request) {
			select {
			case <-request.Context().Done():
			case <-release:
			}
			return
		}
		inner.ServeHTTP(response, request)
	})
}

func (group *shardedGroup) isCrashed(id int) bool {
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.handlers[id] == nil
}

func (group *shardedGroup) leader() int {
	group.mu.Lock()
	defer group.mu.Unlock()
	newestTerm, leaderID := -1, -1
	for id, node := range group.nodes {
		if term, isLeader := node.State(); isLeader && group.handlers[id] != nil && term > newestTerm {
			newestTerm, leaderID = term, id
		}
	}
	return leaderID
}

func (group *shardedGroup) liveServers() []*Server {
	group.mu.Lock()
	defer group.mu.Unlock()
	var live []*Server
	for id, server := range group.servers {
		if group.handlers[id] != nil {
			live = append(live, server)
		}
	}
	return live
}

func (group *shardedGroup) liveStores() []*memstore.Store {
	group.mu.Lock()
	defer group.mu.Unlock()
	var live []*memstore.Store
	for id, store := range group.stores {
		if group.handlers[id] != nil {
			live = append(live, store)
		}
	}
	return live
}

func (cluster *shardedCluster) allGroups() []*shardedGroup {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	var groups []*shardedGroup
	for _, group := range cluster.groups {
		groups = append(groups, group)
	}
	return groups
}

func (cluster *shardedCluster) settledAt() (shardctrl.Config, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	latest, err := cluster.controller.Latest(ctx)
	if err != nil {
		return shardctrl.Config{}, false
	}
	for _, group := range cluster.allGroups() {
		for _, server := range group.liveServers() {
			server.stateMu.RLock()
			done := server.state.Current.Num == latest.Num && server.state.settled()
			server.stateMu.RUnlock()
			if !done {
				return latest, false
			}
		}
	}
	return latest, true
}

func (cluster *shardedCluster) waitSettled(limit time.Duration) shardctrl.Config {
	cluster.t.Helper()
	deadline := time.Now().Add(limit * slowdown())
	for time.Now().Before(deadline) {
		if latest, settled := cluster.settledAt(); settled && latest.Num > 0 {
			return latest
		}
		time.Sleep(50 * time.Millisecond)
	}
	latest, _ := cluster.settledAt()
	for _, group := range cluster.allGroups() {
		for _, server := range group.liveServers() {
			server.stateMu.RLock()
			cluster.t.Logf("group %d: config %d, statuses %v", group.gid, server.state.Current.Num, server.state.Status)
			server.stateMu.RUnlock()
		}
	}
	cluster.t.Fatalf("groups did not settle at config %d within %v", latest.Num, limit)
	return latest
}

func (group *shardedGroup) keysInShard(shard int) int {
	count := 0
	start, end := shardRange(shard)
	for _, store := range group.liveStores() {
		pairs, _ := store.Scan(start, end)
		count += len(pairs)
	}
	return count
}

func (cluster *shardedCluster) nemesis(ctx context.Context, events *[]string) {
	crashed := map[*shardedGroup]int{}
	for {
		select {
		case <-ctx.Done():
			for group, id := range crashed {
				cluster.restart(group, id)
			}
			for _, group := range cluster.allGroups() {
				group.network.Heal()
			}
			return
		case <-time.After(time.Duration(200+rand.IntN(300)) * time.Millisecond):
		}
		groups := cluster.allGroups()
		group := groups[rand.IntN(len(groups))]
		victim := rand.IntN(replicasPerGroup)
		switch rand.IntN(4) {
		case 0:
			var others []int
			for id := range replicasPerGroup {
				if id != victim {
					others = append(others, id)
				}
			}
			group.network.Partition([]int{victim}, others)
			*events = append(*events, fmt.Sprintf("group %d: partition %d", group.gid, victim))
		case 1:
			group.network.Partition([]int{0, 1, 2})
			*events = append(*events, fmt.Sprintf("group %d: heal", group.gid))
		case 2:
			if _, already := crashed[group]; !already {
				cluster.crash(group, victim)
				crashed[group] = victim
				*events = append(*events, fmt.Sprintf("group %d: crash %d", group.gid, victim))
			}
		case 3:
			if id, found := crashed[group]; found {
				cluster.restart(group, id)
				delete(crashed, group)
				*events = append(*events, fmt.Sprintf("group %d: restart %d", group.gid, id))
			}
		}
	}
}
