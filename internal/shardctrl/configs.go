package shardctrl

import (
	"errors"
	"fmt"
	"slices"
)

var (
	ErrLastGroup    = errors.New("shardctrl: the last group cannot leave")
	ErrUnknownGroup = errors.New("shardctrl: unknown group")
	ErrBadShard     = errors.New("shardctrl: shard out of range")
)

// Configs is the controller's state machine: every config ever made, oldest first.
type Configs struct {
	history []Config
}

// NewConfigs starts with config 0: no groups, every shard unassigned.
func NewConfigs() *Configs {
	return &Configs{history: []Config{{Groups: map[int][]string{}}}}
}

// Latest returns a copy of the newest config.
func (configs *Configs) Latest() Config {
	return configs.history[len(configs.history)-1].Clone()
}

// Query returns a copy of config num, or the newest one for a negative num.
func (configs *Configs) Query(num int) (Config, bool) {
	if num < 0 {
		return configs.Latest(), true
	}
	if num >= len(configs.history) {
		return Config{}, false
	}
	return configs.history[num].Clone(), true
}

func (configs *Configs) next() Config {
	next := configs.Latest()
	next.Num++
	return next
}

// Join adds a group with its servers and rebalances. Joining an existing member changes nothing.
func (configs *Configs) Join(gid int, servers []string) error {
	if gid <= 0 {
		return fmt.Errorf("shardctrl: group ID %d must be positive", gid)
	}
	if _, member := configs.Latest().Groups[gid]; member {
		return nil
	}
	next := configs.next()
	next.Groups[gid] = slices.Clone(servers)
	next.Shards = rebalance(next.Shards, next.GroupIDs())
	configs.history = append(configs.history, next)
	return nil
}

// Leave removes groups and gives their shards to the others.
func (configs *Configs) Leave(gids []int) error {
	next := configs.next()
	before := len(next.Groups)
	for _, gid := range gids {
		delete(next.Groups, gid)
	}
	if len(next.Groups) == before {
		return nil
	}
	if len(next.Groups) == 0 {
		return ErrLastGroup
	}
	next.Shards = rebalance(next.Shards, next.GroupIDs())
	configs.history = append(configs.history, next)
	return nil
}

// Move assigns one shard to a group without rebalancing.
func (configs *Configs) Move(shard, gid int) error {
	if shard < 0 || shard >= NumShards {
		return ErrBadShard
	}
	next := configs.next()
	if _, member := next.Groups[gid]; !member {
		return ErrUnknownGroup
	}
	next.Shards[shard] = gid
	configs.history = append(configs.history, next)
	return nil
}
