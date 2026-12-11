package shardctrl

import (
	"errors"
	"fmt"
	"hash/fnv"
	"testing"
)

func shardCounts(config Config) map[int]int {
	counts := map[int]int{}
	for _, gid := range config.Shards {
		counts[gid]++
	}
	return counts
}

func movedShards(before, after Config) int {
	moved := 0
	for shard := range NumShards {
		if before.Shards[shard] != after.Shards[shard] {
			moved++
		}
	}
	return moved
}

func servers(gid int) []string {
	return []string{fmt.Sprintf("g%d-0:8000", gid), fmt.Sprintf("g%d-1:8000", gid)}
}

func TestFirstJoinTakesEveryShard(t *testing.T) {
	configs := NewConfigs()
	if err := configs.Join(1, servers(1)); err != nil {
		t.Fatal(err)
	}
	latest := configs.Latest()
	if latest.Num != 1 || shardCounts(latest)[1] != NumShards {
		t.Fatalf("config %d, counts %v; want config 1 with all %d shards on group 1", latest.Num, shardCounts(latest), NumShards)
	}
	if first, found := configs.Query(0); !found || first.Num != 0 || shardCounts(first)[0] != NumShards {
		t.Fatalf("config 0 = %+v, %v; want every shard unassigned", first, found)
	}
}

func TestJoinMovesTheFewestShards(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	one := configs.Latest()
	configs.Join(2, servers(2))
	two := configs.Latest()
	if moved := movedShards(one, two); moved != 6 {
		t.Fatalf("1 -> 2 groups moved %d shards, want 6", moved)
	}
	configs.Join(3, servers(3))
	three := configs.Latest()
	if moved := movedShards(two, three); moved != 4 {
		t.Fatalf("2 -> 3 groups moved %d shards, want 4", moved)
	}
	counts := shardCounts(three)
	if counts[1] != 4 || counts[2] != 4 || counts[3] != 4 {
		t.Fatalf("counts %v, want 4/4/4", counts)
	}
	if len(three.Groups) != 3 || three.Groups[3][0] != "g3-0:8000" {
		t.Fatalf("groups %v", three.Groups)
	}
}

func TestLeaveMovesOnlyTheLeaversShards(t *testing.T) {
	configs := NewConfigs()
	for gid := 1; gid <= 3; gid++ {
		configs.Join(gid, servers(gid))
	}
	before := configs.Latest()
	if err := configs.Leave([]int{2}); err != nil {
		t.Fatal(err)
	}
	after := configs.Latest()
	for shard := range NumShards {
		if before.Shards[shard] != 2 && before.Shards[shard] != after.Shards[shard] {
			t.Fatalf("shard %d moved from %d to %d although its group stayed", shard, before.Shards[shard], after.Shards[shard])
		}
	}
	counts := shardCounts(after)
	if counts[2] != 0 || counts[1] != 6 || counts[3] != 6 {
		t.Fatalf("counts %v, want 6/6 on groups 1 and 3", counts)
	}
	if _, present := after.Groups[2]; present {
		t.Fatal("group 2 still listed after Leave")
	}
}

func TestRebalanceIsDeterministic(t *testing.T) {
	var want Config
	for run := range 100 {
		configs := NewConfigs()
		for _, gid := range []int{5, 1, 9, 3} {
			configs.Join(gid, servers(gid))
		}
		configs.Leave([]int{9})
		latest := configs.Latest()
		if run == 0 {
			want = latest
			continue
		}
		if latest.Shards != want.Shards {
			t.Fatalf("run %d: %v, run 0: %v", run, latest.Shards, want.Shards)
		}
	}
}

func TestJoinOfAMemberChangesNothing(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	if err := configs.Join(1, servers(1)); err != nil {
		t.Fatal(err)
	}
	if configs.Latest().Num != 1 {
		t.Fatalf("a repeated Join made config %d", configs.Latest().Num)
	}
}

func TestLeaveOfTheLastGroupFails(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	if err := configs.Leave([]int{1}); !errors.Is(err, ErrLastGroup) {
		t.Fatalf("Leave of the only group: %v, want ErrLastGroup", err)
	}
}

func TestMoveAssignsOneShard(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	configs.Join(2, servers(2))
	shard := 0
	target := 3 - configs.Latest().Shards[shard]
	if err := configs.Move(shard, target); err != nil {
		t.Fatal(err)
	}
	if configs.Latest().Shards[shard] != target {
		t.Fatalf("shard %d is on %d, want %d", shard, configs.Latest().Shards[shard], target)
	}
	if err := configs.Move(shard, 7); err == nil {
		t.Fatal("Move to an unknown group succeeded")
	}
}

func TestLatestIsACopy(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	latest := configs.Latest()
	latest.Groups[1][0] = "changed"
	latest.Groups[42] = nil
	if again := configs.Latest(); again.Groups[1][0] != "g1-0:8000" || len(again.Groups) != 1 {
		t.Fatalf("Latest shares memory with the stored config: %v", again.Groups)
	}
}

func TestShardOfIsStableAndInRange(t *testing.T) {
	seen := map[int]bool{}
	for index := range 1000 {
		key := []byte(fmt.Sprintf("key-%d", index))
		shard := ShardOf(key)
		if shard < 0 || shard >= NumShards || shard != ShardOf(key) {
			t.Fatalf("ShardOf(%q) = %d", key, shard)
		}
		seen[shard] = true
	}
	if len(seen) != NumShards {
		t.Fatalf("1000 keys hit only %d shards", len(seen))
	}
}

func TestLeaveOfANonMemberChangesNothing(t *testing.T) {
	configs := NewConfigs()
	configs.Join(1, servers(1))
	configs.Join(2, servers(2))
	if err := configs.Leave([]int{7}); err != nil || configs.Latest().Num != 2 {
		t.Fatalf("Leave of a non-member: %v, config %d; want no new config", err, configs.Latest().Num)
	}
}

func TestShardOfHashTag(t *testing.T) {
	wholeKey := func(key string) int {
		hash := fnv.New32a()
		hash.Write([]byte(key))
		return int(hash.Sum32() % NumShards)
	}
	for index := range 50 {
		tag := fmt.Sprintf("ward-%d", index)
		if ShardOf([]byte("{"+tag+"}alice")) != ShardOf([]byte("{"+tag+"}bob")) || ShardOf([]byte("{"+tag+"}alice")) != wholeKey(tag) {
			t.Fatalf("keys tagged %q are not in the tag's shard", tag)
		}
	}
	for _, key := range []string{"{}alice", "{ward-1", "ward-1}", "plain-key", "a}{b"} {
		if ShardOf([]byte(key)) != wholeKey(key) {
			t.Fatalf("ShardOf(%q) = %d, want the whole key's shard %d", key, ShardOf([]byte(key)), wholeKey(key))
		}
	}
	if ShardOf([]byte("x{t}y{u}")) != wholeKey("t") {
		t.Fatal("only the first {tag} counts")
	}
}
