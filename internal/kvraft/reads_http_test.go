package kvraft

import (
	"github.com/theaveasso/YAD/internal/kvclient"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func TestFollowerReadsSpreadAcrossReplicas(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	config := cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	key := keyInShard(shardsOf(config, second.gid)[0])

	store := kvclient.NewRemoteStore(first.addresses[:1])
	defer store.Close()
	if err := store.Put(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	store.ReadMode = ReadFollower
	for range 30 {
		if value, err := store.Get(key); err != nil || string(value) != "v" {
			t.Fatalf("follower read through group 1 = %q, %v", value, err)
		}
	}
	for id, server := range second.liveServers() {
		served := server.reads.count(OperationGet, pathFollower) + server.reads.count(OperationGet, pathReadIndex)
		if served == 0 {
			t.Errorf("replica %d of group 2 served no reads: follower reads are not spread over the owning group", id)
		}
	}
}

func TestReadMetricsAndBadReadMode(t *testing.T) {
	cluster := newHTTPCluster(t)
	leaderURL := cluster.leaderURL()
	store := remoteStoreFor(cluster, cluster.leader())
	defer store.Close()
	if err := store.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, mode := range readModes {
		store.ReadMode = mode
		if value, err := store.Get([]byte("k")); err != nil || string(value) != "v" {
			t.Fatalf("%s read = %q, %v", mode, value, err)
		}
	}
	leader := cluster.servers[cluster.leader()]
	store.ReadMode = ReadLease
	for attempt := 0; attempt < 20 && leader.reads.count(OperationGet, pathLease) == 0; attempt++ {
		waitForLease(t, leader)
		store.Get([]byte("k"))
	}

	response, err := http.Get(leaderURL + "/kv/k?read=sometimes")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("read=sometimes answered %d, want 400", response.StatusCode)
	}

	response, err = http.Get(leaderURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	for _, want := range []string{
		`yad_reads_total{group="1",operation="get",path="log"} 1`,
		`yad_reads_total{group="1",operation="get",path="lease"} `,
		`yad_read_duration_seconds_count{group="1",path="lease"} `,
		`yad_raft_lease_held{group="1"} `,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}

func TestChangesFromAFollower(t *testing.T) {
	cluster := newHTTPCluster(t)
	followerID := cluster.followerID()
	store := remoteStoreFor(cluster, followerID)
	defer store.Close()
	for _, value := range []string{"1", "2", "3"} {
		if err := store.Put([]byte(tagged+"x"), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	store.ReadMode = ReadFollower
	var events []ChangeEvent
	for position := uint64(0); position < 3; {
		batch, err := store.Changes(taggedShard(), position, 10, 0, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events {
			if event.Ts != position+1 {
				t.Fatalf("event %d after position %d", event.Ts, position)
			}
			position = event.Ts
			events = append(events, event)
		}
	}
	if last := events[len(events)-1].Writes[0].Value; last != "3" {
		t.Fatalf("last event wrote %q, want 3", last)
	}
	if served := cluster.servers[followerID].reads.count(OperationChanges, pathFollower); served == 0 {
		t.Fatal("the follower served no feed reads: they went to the leader")
	}
}

type statusCounter struct {
	http.ResponseWriter
	misdirected *atomic.Int64
}

func (counter statusCounter) WriteHeader(status int) {
	if status == http.StatusMisdirectedRequest {
		counter.misdirected.Add(1)
	}
	counter.ResponseWriter.WriteHeader(status)
}

func (group *shardedGroup) countMisdirected() *atomic.Int64 {
	misdirected := &atomic.Int64{}
	group.mu.Lock()
	defer group.mu.Unlock()
	for id, inner := range group.handlers {
		group.handlers[id] = http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			inner.ServeHTTP(statusCounter{ResponseWriter: response, misdirected: misdirected}, request)
		})
	}
	return misdirected
}

func TestFollowerReadsDoNotMisleadTheRouterAboutTheLeader(t *testing.T) {
	cluster := newShardedCluster(t, ServerOptions{})
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	config := cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	key := keyInShard(shardsOf(config, second.gid)[0])
	writer := kvclient.NewRemoteStore(first.addresses[:1])
	defer writer.Close()
	reader := kvclient.NewRemoteStore(first.addresses[:1])
	reader.ReadMode = ReadFollower
	defer reader.Close()
	if err := writer.Put(key, []byte("warm")); err != nil {
		t.Fatal(err)
	}
	misdirected := second.countMisdirected()
	for round := 1; round <= 6; round++ {
		for range round {
			if _, err := reader.Get(key); err != nil {
				t.Fatal(err)
			}
		}
		if err := writer.Put(key, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if count := misdirected.Load(); count > 0 {
		t.Fatalf("puts after follower reads were sent to a follower %d times: a follower read was remembered as the group's leader", count)
	}
}
