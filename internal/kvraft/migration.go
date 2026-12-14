package kvraft

import (
	"context"
	"fmt"
	"github.com/theaveasso/YAD/internal/kv"
	"log"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

// ConfigSource is how a group reads shard configs and joins; *shardctrl.Client is one.
type ConfigSource interface {
	Query(ctx context.Context, num int) (shardctrl.Config, error)
	Latest(ctx context.Context) (shardctrl.Config, error)
	Join(ctx context.Context, gid int, servers []string) error
}

// ShardPayload is a shard as it moves between groups: its stored versions and its per-client and transaction state.
type ShardPayload struct {
	Pairs        []kv.KV
	LastSequence map[uint64]uint64
	TxnState     shardTxnState
}

// ShardTransport moves shards between groups.
type ShardTransport interface {
	FetchShard(ctx context.Context, servers []string, configNum, shard int) (ShardPayload, error)
	DeleteShard(ctx context.Context, servers []string, configNum, shard int) error
}

const (
	migrationInterval = 100 * time.Millisecond
	migrationTimeout  = 2 * time.Second
	shardStepTimeout  = 4 * time.Second
	reproposeAfter    = time.Second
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
	proposedAt := map[string]time.Time{}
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
		server.migrateOnce(proposedAt)
	}
}

func (server *Server) migrateOnce(proposedAt map[string]time.Time) {
	for key, at := range proposedAt {
		if time.Since(at) >= reproposeAfter {
			delete(proposedAt, key)
		}
	}
	view := server.migrationView()
	if view.settled {
		ctx, cancel := context.WithTimeout(context.Background(), migrationTimeout)
		defer cancel()
		server.joinIfNew(ctx, view)
		if next, err := server.options.Controller.Query(ctx, view.current.Num+1); err == nil {
			server.proposeOnce(proposedAt, Command{Operation: OperationReconfigure, Config: next, ConfigNum: next.Num})
		}
		return
	}
	for shard, status := range view.status {
		previousOwner := view.previous.Groups[view.previous.Shards[shard]]
		switch status {
		case shardPulling:
			if recentlyProposed(proposedAt, OperationInstallShard, view.current.Num, shard) {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), shardStepTimeout)
			payload, err := server.options.ShardTransport.FetchShard(ctx, previousOwner, view.current.Num, shard)
			cancel()
			if err == nil {
				server.proposeOnce(proposedAt, Command{Operation: OperationInstallShard, ConfigNum: view.current.Num, Shard: shard, Pairs: payload.Pairs, LastSequence: payload.LastSequence, TxnState: payload.TxnState})
			}
		case shardConfirming:
			if recentlyProposed(proposedAt, OperationShardConfirmed, view.current.Num, shard) {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), shardStepTimeout)
			err := server.options.ShardTransport.DeleteShard(ctx, previousOwner, view.current.Num, shard)
			cancel()
			if err == nil {
				server.proposeOnce(proposedAt, Command{Operation: OperationShardConfirmed, ConfigNum: view.current.Num, Shard: shard})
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

func proposalKey(operation string, configNum, shard int) string {
	return fmt.Sprintf("%s/%d/%d", operation, configNum, shard)
}

func recentlyProposed(proposedAt map[string]time.Time, operation string, configNum, shard int) bool {
	return time.Since(proposedAt[proposalKey(operation, configNum, shard)]) < reproposeAfter
}

func (server *Server) proposeOnce(proposedAt map[string]time.Time, command Command) {
	if recentlyProposed(proposedAt, command.Operation, command.ConfigNum, command.Shard) {
		return
	}
	encoded, err := encodeCommand(command)
	if err != nil {
		panic(err)
	}
	if _, _, isLeader := server.node.Propose(encoded); isLeader {
		proposedAt[proposalKey(command.Operation, command.ConfigNum, command.Shard)] = time.Now()
	}
}
