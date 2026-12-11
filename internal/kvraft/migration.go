package kvraft

import (
	"context"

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
