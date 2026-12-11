package shardctrl

import (
	"cmp"
	"slices"
)

func rebalance(current [NumShards]int, groups []int) [NumShards]int {
	var assigned [NumShards]int
	if len(groups) == 0 {
		return assigned
	}
	groups = slices.Sorted(slices.Values(groups))

	owned := map[int][]int{}
	var pool []int
	for shard, gid := range current {
		if slices.Contains(groups, gid) {
			owned[gid] = append(owned[gid], shard)
		} else {
			pool = append(pool, shard)
		}
	}

	byLoad := slices.Clone(groups)
	slices.SortStableFunc(byLoad, func(left, right int) int {
		return cmp.Compare(len(owned[right]), len(owned[left]))
	})
	target := map[int]int{}
	for position, gid := range byLoad {
		target[gid] = NumShards / len(groups)
		if position < NumShards%len(groups) {
			target[gid]++
		}
	}

	for _, gid := range groups {
		for len(owned[gid]) > target[gid] {
			last := len(owned[gid]) - 1
			pool = append(pool, owned[gid][last])
			owned[gid] = owned[gid][:last]
		}
	}
	slices.Sort(pool)
	for _, gid := range groups {
		for len(owned[gid]) < target[gid] {
			owned[gid] = append(owned[gid], pool[0])
			pool = pool[1:]
		}
	}

	for gid, shards := range owned {
		for _, shard := range shards {
			assigned[shard] = gid
		}
	}
	return assigned
}
