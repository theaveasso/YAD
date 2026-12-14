package kvraft

import (
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

const testInternalToken = "test-internal-token"

func TestShardPullSkipsAHungReplicaOfTheOldOwner(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	first := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	store := kvclient.NewRemoteStore(first.addresses)
	defer store.Close()
	written := writeShardedKeys(t, store, 40)
	first.hang(t, 0, func(request *http.Request) bool {
		return strings.HasPrefix(request.URL.Path, wire.FetchShardPath)
	})

	second := cluster.addGroup(2)
	config := cluster.waitSettled(8 * time.Second)
	if len(shardsOf(config, 2)) != 6 {
		t.Fatalf("config %d: %v", config.Num, config.Shards)
	}
	throughSecond := kvclient.NewRemoteStore(second.addresses)
	defer throughSecond.Close()
	expectShardedKeys(t, throughSecond, written)
}

func TestRouteGivesUpOnAHungForwardWithinItsBudget(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	group := cluster.addGroup(1)
	cluster.waitSettled(10 * time.Second)
	leader := group.leader()
	follower := (leader + 1) % replicasPerGroup
	group.hang(t, leader, func(request *http.Request) bool {
		return request.Header.Get(wire.ForwardedHeader) != ""
	})
	started := time.Now()
	status, _, _ := send(t, "PUT", "http://"+group.addresses[follower]+"/kv/hung-forward", "value", nil)
	elapsed := time.Since(started)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("PUT through a follower whose leader hangs: status %d, want 503", status)
	}
	if elapsed > httpForTest.routeTimeout+time.Second {
		t.Fatalf("PUT took %v; the route budget is %v", elapsed, httpForTest.routeTimeout)
	}
}

func TestShardDeleteWithoutTheInternalTokenIsRefused(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	group := cluster.addGroup(1)
	config := cluster.waitSettled(10 * time.Second)
	store := kvclient.NewRemoteStore(group.addresses)
	defer store.Close()
	written := writeShardedKeys(t, store, 40)
	leader := group.leader()
	for _, token := range []string{"", "wrong-token"} {
		headers := map[string]string{}
		if token != "" {
			headers[wire.InternalTokenHeader] = token
		}
		for shard := range 12 {
			url := "http://" + group.addresses[leader] + wire.DeleteShardPath + "?config=" + strconv.Itoa(config.Num) + "&shard=" + strconv.Itoa(shard)
			if status, _, _ := send(t, "POST", url, "", headers); status != http.StatusForbidden {
				t.Fatalf("delete of shard %d with token %q: status %d, want 403", shard, token, status)
			}
			fetch := strings.Replace(url, wire.DeleteShardPath, wire.FetchShardPath, 1)
			if status, _, _ := send(t, "POST", fetch, "", headers); status != http.StatusForbidden {
				t.Fatalf("fetch of shard %d with token %q: status %d, want 403", shard, token, status)
			}
		}
	}
	expectShardedKeys(t, store, written)
}
