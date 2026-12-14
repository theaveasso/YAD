package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
)

func waitForShards(t *testing.T, processes []*clusterProcess, minimumConfig, wantShards int) kvraft.Status {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, process := range processes {
			if nodeStatus, err := status(process.httpAddr); err == nil && nodeStatus.Leader && nodeStatus.ConfigNum >= minimumConfig && len(nodeStatus.Shards) == wantShards {
				return nodeStatus
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no leader serving %d shards at config >= %d within 20s", wantShards, minimumConfig)
	return kvraft.Status{}
}

func TestShardedProcessesMoveShardsToANewGroup(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 9 server processes")
	}
	controllers := startClusterWith(t, 3, []string{"--role", "controller"}, nil)
	controllerFlag := "--controller=" + strings.Join(httpAddressesOf(controllers), ",")

	token := []string{"YAD_INTERNAL_TOKEN=test-internal-token"}
	first := startClusterWith(t, 3, []string{"--group", "1", controllerFlag}, token)
	waitForShards(t, first, 1, 12)
	client := kvclient.NewRemoteStore(httpAddressesOf(first))
	putNumbered(t, client, "sharded", 60)

	second := startClusterWith(t, 3, []string{"--group", "2", controllerFlag}, token)
	started := time.Now()
	secondStatus := waitForShards(t, second, 2, 6)
	firstStatus := waitForShards(t, first, 2, 6)
	t.Logf("group 2 started; 6 shards moved in %v; group 1 serves %v, group 2 serves %v", time.Since(started).Round(time.Millisecond), firstStatus.Shards, secondStatus.Shards)
	if len(firstStatus.Shards)+len(secondStatus.Shards) != 12 || len(secondStatus.Shards) != 6 {
		t.Fatalf("shards split %v / %v, want 6 / 6", firstStatus.Shards, secondStatus.Shards)
	}

	throughSecond := kvclient.NewRemoteStore(httpAddressesOf(second))
	for number := range 60 {
		value, err := throughSecond.Get([]byte(fmt.Sprintf("sharded-%03d", number)))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("sharded-%03d = %q, %v", number, value, err)
		}
	}
}
