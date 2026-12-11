package kvraft

import (
	"context"
	"log"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

// ConfigSource is how a group reads shard configs and joins; *shardctrl.Client is one.
type ConfigSource interface {
	Query(ctx context.Context, num int) (shardctrl.Config, error)
	Latest(ctx context.Context) (shardctrl.Config, error)
	Join(ctx context.Context, gid int, servers []string) error
}

// ShardTransport moves shards between groups.
type ShardTransport interface {
	FetchShard(ctx context.Context, servers []string, configNum, shard int) ([]kv.KV, map[uint64]uint64, error)
	DeleteShard(ctx context.Context, servers []string, configNum, shard int) error
}

const (
	migrationInterval = 100 * time.Millisecond
	migrationTimeout  = 2 * time.Second
)

type migrationView struct {
	current  shardctrl.Config
	previous shardctrl.Config
	status   [shardctrl.NumShards]shardStatus
	settled  bool
}

func (server *Server) migrationView() migrationView {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return migrationView{
		current:  server.state.Current.Clone(),
		previous: server.state.Previous.Clone(),
		status:   server.state.Status,
		settled:  server.state.settled(),
	}
}

func (server *Server) runMigration(stop <-chan struct{}) {
	ticker := time.NewTicker(migrationInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		if !server.IsLeader() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), migrationTimeout)
		server.migrateOnce(ctx)
		cancel()
	}
}

func (server *Server) migrateOnce(ctx context.Context) {
	view := server.migrationView()
	if view.settled {
		server.joinIfNew(ctx, view)
		if next, err := server.options.Controller.Query(ctx, view.current.Num+1); err == nil {
			server.proposeInternal(Command{Operation: OperationReconfigure, Config: next})
		}
		return
	}
	for shard, status := range view.status {
		previousOwner := view.previous.Groups[view.previous.Shards[shard]]
		switch status {
		case shardPulling:
			pairs, lastSequence, err := server.options.ShardTransport.FetchShard(ctx, previousOwner, view.current.Num, shard)
			if err == nil {
				server.proposeInternal(Command{Operation: OperationInstallShard, ConfigNum: view.current.Num, Shard: shard, Pairs: pairs, LastSequence: lastSequence})
			}
		case shardConfirming:
			if err := server.options.ShardTransport.DeleteShard(ctx, previousOwner, view.current.Num, shard); err == nil {
				server.proposeInternal(Command{Operation: OperationShardConfirmed, ConfigNum: view.current.Num, Shard: shard})
			}
		}
	}
}

func (server *Server) joinIfNew(ctx context.Context, view migrationView) {
	if view.current.Num != 0 {
		return
	}
	latest, err := server.options.Controller.Latest(ctx)
	if err != nil {
		return
	}
	if _, member := latest.Groups[server.options.Group]; member {
		return
	}
	if err := server.options.Controller.Join(ctx, server.options.Group, server.options.GroupServers); err != nil {
		log.Printf("group %d: join: %v", server.options.Group, err)
	}
}

func (server *Server) proposeInternal(command Command) {
	encoded, err := encodeCommand(command)
	if err != nil {
		panic(err)
	}
	server.node.Propose(encoded)
}
