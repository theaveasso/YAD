// Package backup takes consistent backups of a whole YAD cluster into an object store and checks them before a restore.
package backup

import (
	"fmt"
	"maps"
	"slices"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	StatusAbsent     = "absent"
	StatusServing    = "serving"
	StatusPulling    = "pulling"
	StatusHandoff    = "handoff"
	StatusConfirming = "confirming"
)

// GroupCut is what a captured group snapshot says about shard ownership.
type GroupCut struct {
	Group    int
	Config   shardctrl.Config
	Status   [shardctrl.NumShards]string
	Protocol int
}

func (cut GroupCut) serves(shard int) bool {
	return cut.Status[shard] == StatusServing || cut.Status[shard] == StatusConfirming
}

// CheckCut reports whether the captured groups and the controller history form one consistent cluster: every shard held by exactly one group.
func CheckCut(history []shardctrl.Config, groups []GroupCut) error {
	if len(history) == 0 {
		return fmt.Errorf("backup: the controller history is empty")
	}
	latest := history[len(history)-1]
	if len(latest.Groups) == 0 {
		return fmt.Errorf("backup: the controller's newest config %d has no groups", latest.Num)
	}
	byGroup := map[int]GroupCut{}
	for _, cut := range groups {
		if _, member := latest.Groups[cut.Group]; !member {
			return fmt.Errorf("backup: group %d is not in the controller's newest config %d", cut.Group, latest.Num)
		}
		if cut.Config.Num > latest.Num {
			return fmt.Errorf("backup: group %d is at config %d, past the controller's newest %d", cut.Group, cut.Config.Num, latest.Num)
		}
		if cut.Config.Shards != history[cut.Config.Num].Shards {
			return fmt.Errorf("backup: group %d's config %d assigns shards %v, the controller's assigns %v", cut.Group, cut.Config.Num, cut.Config.Shards, history[cut.Config.Num].Shards)
		}
		byGroup[cut.Group] = cut
	}
	for _, gid := range slices.Sorted(maps.Keys(latest.Groups)) {
		if _, captured := byGroup[gid]; !captured {
			return fmt.Errorf("backup: group %d of the controller's newest config %d was not captured", gid, latest.Num)
		}
	}
	for shard := range shardctrl.NumShards {
		holders := shardHolders(byGroup, shard)
		if len(holders) != 1 {
			return fmt.Errorf("backup: shard %d is held by groups %v, want exactly one", shard, holders)
		}
	}
	return nil
}

func shardHolders(byGroup map[int]GroupCut, shard int) []int {
	var holders []int
	for _, gid := range slices.Sorted(maps.Keys(byGroup)) {
		cut := byGroup[gid]
		switch {
		case cut.serves(shard):
			holders = append(holders, gid)
		case cut.Status[shard] == StatusHandoff && !installedAtNewOwner(byGroup, cut, shard):
			holders = append(holders, gid)
		}
	}
	return holders
}

func installedAtNewOwner(byGroup map[int]GroupCut, oldOwner GroupCut, shard int) bool {
	newOwner, captured := byGroup[oldOwner.Config.Shards[shard]]
	return captured && newOwner.Config.Num >= oldOwner.Config.Num && newOwner.serves(shard)
}
