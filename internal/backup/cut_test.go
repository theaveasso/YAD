package backup

import (
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func configWith(num int, owners map[int][]int) shardctrl.Config {
	config := shardctrl.Config{Num: num, Groups: map[int][]string{}}
	for gid, shards := range owners {
		config.Groups[gid] = []string{"server"}
		for _, shard := range shards {
			config.Shards[shard] = gid
		}
	}
	return config
}

func twoGroupHistory() []shardctrl.Config {
	first := configWith(1, map[int][]int{1: {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}})
	second := configWith(2, map[int][]int{1: {0, 1, 2, 3, 4, 5}, 2: {6, 7, 8, 9, 10, 11}})
	moved := configWith(3, map[int][]int{1: {0, 1, 2, 3, 4}, 2: {5, 6, 7, 8, 9, 10, 11}})
	return []shardctrl.Config{{Groups: map[int][]string{}}, first, second, moved}
}

func settledCut(history []shardctrl.Config, gid, num int) GroupCut {
	cut := GroupCut{Group: gid, Config: history[num]}
	for shard := range shardctrl.NumShards {
		cut.Status[shard] = StatusAbsent
		if history[num].Shards[shard] == gid {
			cut.Status[shard] = StatusServing
		}
	}
	return cut
}

func TestCutAcceptsSettledGroups(t *testing.T) {
	history := twoGroupHistory()
	if err := CheckCut(history, []GroupCut{settledCut(history, 1, 3), settledCut(history, 2, 3)}); err != nil {
		t.Fatal(err)
	}
}

func TestCutAcceptsEveryMidMoveState(t *testing.T) {
	history := twoGroupHistory()
	cases := map[string]struct{ oldOwner, newOwner GroupCut }{}

	oldHandoff := settledCut(history, 1, 3)
	oldHandoff.Status[5] = StatusHandoff
	pulling := settledCut(history, 2, 3)
	pulling.Status[5] = StatusPulling
	cases["new owner pulling, old owner in handoff"] = struct{ oldOwner, newOwner GroupCut }{oldHandoff, pulling}

	confirming := settledCut(history, 2, 3)
	confirming.Status[5] = StatusConfirming
	cases["new owner confirming, old owner still in handoff"] = struct{ oldOwner, newOwner GroupCut }{oldHandoff, confirming}
	cases["new owner confirming, old owner deleted its copy"] = struct{ oldOwner, newOwner GroupCut }{settledCut(history, 1, 3), confirming}

	cases["new owner still at the older config, old owner in handoff"] = struct{ oldOwner, newOwner GroupCut }{oldHandoff, settledCut(history, 2, 2)}

	oldLagging := settledCut(history, 1, 2)
	cases["new owner pulling, old owner still serving at the older config"] = struct{ oldOwner, newOwner GroupCut }{oldLagging, pulling}

	for name, groups := range cases {
		if err := CheckCut(history, []GroupCut{groups.oldOwner, groups.newOwner}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCutRefusesNonSimultaneousCaptures(t *testing.T) {
	history := twoGroupHistory()
	pulling := settledCut(history, 2, 3)
	pulling.Status[5] = StatusPulling
	err := CheckCut(history, []GroupCut{settledCut(history, 1, 3), pulling})
	if err == nil || !strings.Contains(err.Error(), "shard 5") {
		t.Fatalf("old owner deleted, new owner pulling: got %v, want a refusal naming shard 5", err)
	}
}

func TestCutRefusesTwoServers(t *testing.T) {
	history := twoGroupHistory()
	doubled := settledCut(history, 1, 3)
	doubled.Status[5] = StatusServing
	err := CheckCut(history, []GroupCut{doubled, settledCut(history, 2, 3)})
	if err == nil || !strings.Contains(err.Error(), "shard 5") {
		t.Fatalf("two groups serve shard 5: got %v", err)
	}
}

func TestCutRefusesConfigMismatch(t *testing.T) {
	history := twoGroupHistory()
	wrong := settledCut(history, 2, 3)
	wrong.Config.Shards[0] = 2
	if err := CheckCut(history, []GroupCut{settledCut(history, 1, 3), wrong}); err == nil {
		t.Fatal("a group whose config 3 differs from the controller's was accepted")
	}
	ahead := settledCut(history, 2, 3)
	ahead.Config.Num = 4
	if err := CheckCut(history, []GroupCut{settledCut(history, 1, 3), ahead}); err == nil {
		t.Fatal("a group ahead of the controller was accepted")
	}
}

func TestCutRefusesMissingOrExtraGroup(t *testing.T) {
	history := twoGroupHistory()
	if err := CheckCut(history, []GroupCut{settledCut(history, 1, 3)}); err == nil || !strings.Contains(err.Error(), "group 2") {
		t.Fatalf("missing group 2: got %v", err)
	}
	extra := settledCut(history, 3, 3)
	if err := CheckCut(history, []GroupCut{settledCut(history, 1, 3), settledCut(history, 2, 3), extra}); err == nil || !strings.Contains(err.Error(), "group 3") {
		t.Fatalf("extra group 3: got %v", err)
	}
}

func TestCutRefusesEmptyController(t *testing.T) {
	if err := CheckCut([]shardctrl.Config{{Groups: map[int][]string{}}}, nil); err == nil {
		t.Fatal("a controller with no groups was accepted")
	}
}
