// Package shardctrl keeps the numbered shard configurations of a YAD cluster: which replica group owns each shard.
package shardctrl

import (
	"bytes"
	"hash/fnv"
	"maps"
	"slices"
)

// NumShards is the fixed number of shards the key space is hashed into.
const NumShards = 12

// Config is one numbered assignment of shards to replica groups. Group 0 means "no group".
type Config struct {
	Num    int
	Shards [NumShards]int
	Groups map[int][]string
}

// ShardOf returns the shard a key belongs to; a key with a non-empty {tag} is placed by its tag alone.
func ShardOf(key []byte) int {
	hash := fnv.New32a()
	hash.Write(hashTag(key))
	return int(hash.Sum32() % NumShards)
}

func hashTag(key []byte) []byte {
	open := bytes.IndexByte(key, '{')
	if open < 0 {
		return key
	}
	length := bytes.IndexByte(key[open+1:], '}')
	if length <= 0 {
		return key
	}
	return key[open+1 : open+1+length]
}

// Clone returns a copy that shares no memory with config.
func (config Config) Clone() Config {
	copied := Config{Num: config.Num, Shards: config.Shards, Groups: make(map[int][]string, len(config.Groups))}
	for gid, servers := range config.Groups {
		copied.Groups[gid] = slices.Clone(servers)
	}
	return copied
}

// GroupIDs returns the config's group IDs in ascending order.
func (config Config) GroupIDs() []int {
	return slices.Sorted(maps.Keys(config.Groups))
}
