package kvhttp

import (
	"context"
	"github.com/theaveasso/YAD/internal/kvraft"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	// RouteTimeout is the most a routed request spends forwarding and retrying before it answers.
	RouteTimeout       = 2 * time.Second
	routeRetryPause    = 20 * time.Millisecond
	configRefreshEvery = 250 * time.Millisecond
	configRefreshFloor = 10 * time.Millisecond
)

type router struct {
	server   *kvraft.Server
	selfID   int
	peerHTTP map[int]string

	spread atomic.Uint64

	mu          sync.Mutex
	config      shardctrl.Config
	refreshedAt time.Time
	leaders     map[int]string
}

func newRouter(server *kvraft.Server, selfID int, peerHTTP map[int]string) *router {
	return &router{server: server, selfID: selfID, peerHTTP: peerHTTP, leaders: map[int]string{}}
}

func (router *router) standaloneConfig() shardctrl.Config {
	group := router.server.Group()
	config := shardctrl.Config{Groups: map[int][]string{}}
	for shard := range config.Shards {
		config.Shards[shard] = group
	}
	ids := make([]int, 0, len(router.peerHTTP))
	for id := range router.peerHTTP {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		config.Groups[group] = append(config.Groups[group], router.peerHTTP[id])
	}
	return config
}

func (router *router) currentConfig(ctx context.Context, force bool) shardctrl.Config {
	controller := router.server.Controller()
	if controller == nil {
		return router.standaloneConfig()
	}
	router.mu.Lock()
	age := time.Since(router.refreshedAt)
	cached := router.config
	router.mu.Unlock()
	if age < configRefreshFloor || (!force && age < configRefreshEvery && cached.Num > 0) {
		return cached
	}
	latest, err := controller.Latest(ctx)
	router.mu.Lock()
	defer router.mu.Unlock()
	router.refreshedAt = time.Now()
	if err == nil && latest.Num >= router.config.Num {
		router.config = latest
	}
	if router.config.Num == 0 {
		router.config = router.server.CurrentConfig()
	}
	return router.config
}

func (router *router) pickServer(gid int, servers []string, attempt int) string {
	if leaderID := router.server.LeaderID(); gid == router.server.Group() && leaderID != router.selfID {
		if address, known := router.peerHTTP[leaderID]; known {
			return address
		}
	}
	router.mu.Lock()
	defer router.mu.Unlock()
	if hint := router.leaders[gid]; hint != "" {
		return hint
	}
	return servers[attempt%len(servers)]
}

func isFollowerRead(command kvraft.Command) bool {
	switch command.Operation {
	case kvraft.OperationGet, kvraft.OperationSnapshotGet, kvraft.OperationChanges, kvraft.OperationChangesSnapshot, kvraft.OperationTxnScan:
		return command.Read == kvraft.ReadFollower
	}
	return false
}

func (router *router) anyServer(servers []string) string {
	return servers[router.spread.Add(1)%uint64(len(servers))]
}

func (router *router) rememberLeader(gid int, address string) {
	router.mu.Lock()
	defer router.mu.Unlock()
	router.leaders[gid] = address
}

func (router *router) route(ctx context.Context, forward forwarder, command kvraft.Command) answer {
	shard := kvraft.CommandShard(command)
	routeCtx, cancel := context.WithTimeout(ctx, RouteTimeout)
	defer cancel()
	last := answer{status: 503, text: "no group answered for this key in time", outcome: "timeout"}
	forceRefresh := false
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return cancelledAnswer(ctx.Err())
		}
		if attempt > 0 {
			select {
			case <-routeCtx.Done():
				if ctx.Err() != nil {
					return cancelledAnswer(ctx.Err())
				}
				return last
			case <-time.After(routeRetryPause):
			}
		}
		config := router.currentConfig(routeCtx, forceRefresh)
		forceRefresh = false
		gid := config.Shards[shard]
		servers := config.Groups[gid]
		ownGroup := gid == router.server.Group()
		local := ownGroup && (router.server.IsLeader() || router.server.ReadsLocally(command))
		address := ""
		if isFollowerRead(command) && len(servers) > 0 {
			address = router.anyServer(servers)
			local = ownGroup && (attempt == 0 || address == router.peerHTTP[router.selfID])
		}
		if len(servers) == 0 && !local {
			last = answer{status: 503, text: "no group owns shard " + strconv.Itoa(shard) + " yet", outcome: "wrong_group"}
			forceRefresh = true
			continue
		}

		if local {
			result := router.withinBudget(ctx, executeLocally(routeCtx, router.server, command, router.selfID, router.peerHTTP))
			switch {
			case result.status == 409:
				forceRefresh, last = true, result
			case result.status == 421, result.frozen:
				last = result
			default:
				return result
			}
			continue
		}
		if address == "" {
			address = router.pickServer(gid, servers, attempt)
		}
		result := router.withinBudget(ctx, forward(routeCtx, address))
		learnsLeader := !isFollowerRead(command)
		switch {
		case result.status == 421 && learnsLeader:
			router.rememberLeader(gid, result.leaderHint)
			last = result
		case result.status == 409:
			forceRefresh, last = true, result
		case result.status == 421, result.frozen:
			last = result
		case result.outcome == "forward_failed":
			if learnsLeader {
				router.rememberLeader(gid, "")
			}
			if !result.unreachable {
				return result
			}
			last = result
		default:
			if learnsLeader {
				router.rememberLeader(gid, address)
			}
			return result
		}
	}
}

func (router *router) withinBudget(ctx context.Context, result answer) answer {
	if result.outcome != "cancelled" || ctx.Err() != nil {
		return result
	}
	return answer{status: http.StatusServiceUnavailable, text: "no answer within the route budget: " + result.text, outcome: "timeout"}
}
