//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	moveClients        = 6
	moveKeys           = 30
	addGroupAfter      = 15 * time.Second
	workloadAfterMove  = 15 * time.Second
	migrationLimit     = 4 * time.Minute
	movedMarkerKeys    = 120
	minimumMoveHistory = 500
)

func latestConfig(t *testing.T) shardctrl.Config {
	t.Helper()
	newest := shardctrl.Config{Num: -1}
	for deadline := time.Now().Add(15 * time.Second); newest.Num < 0 && time.Now().Before(deadline); {
		for _, podName := range groupPods(controllerGroup) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			output, err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "2", "localhost:8000/ctrl/query").Output()
			cancel()
			var config shardctrl.Config
			if err == nil && json.Unmarshal(output, &config) == nil && config.Num > newest.Num {
				newest = config
			}
		}
		if newest.Num < 0 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if newest.Num < 0 {
		t.Fatal("no controller replica answered /ctrl/query")
	}
	return newest
}

func ownedShards(config shardctrl.Config, group int) []int {
	var shards []int
	for shard, owner := range config.Shards {
		if owner == group {
			shards = append(shards, shard)
		}
	}
	return shards
}

func settledOn(t *testing.T, config shardctrl.Config) bool {
	t.Helper()
	for _, group := range config.GroupIDs() {
		_, status := groupLeader(group)
		if status.ConfigNum != config.Num || !slices.Equal(status.Shards, ownedShards(config, group)) {
			return false
		}
	}
	return true
}

func waitForMove(t *testing.T, newGroup int) shardctrl.Config {
	t.Helper()
	started := time.Now()
	for time.Since(started) < migrationLimit {
		config := latestConfig(t)
		if _, member := config.Groups[newGroup]; member && settledOn(t, config) {
			return config
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("group %d did not join and settle within %v", newGroup, migrationLimit)
	return shardctrl.Config{}
}

func addGroup(t *testing.T) {
	t.Helper()
	output, err := exec.Command("make", "-C", "../..", "add-group").CombinedOutput()
	if err != nil {
		t.Fatalf("make add-group: %v\n%s", err, output)
	}
}

func getWithoutForwarding(t *testing.T, address, key string) (int, string) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, "http://"+address+"/kv/"+key, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set(kvraft.ForwardedHeader, "1")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, err.Error()
	}
	defer response.Body.Close()
	var body [4096]byte
	length, _ := response.Body.Read(body[:])
	return response.StatusCode, string(body[:length])
}

func TestE2EAddNodeShardsMoveLive(t *testing.T) {
	if err := stopChaos(); err != nil {
		t.Fatalf("removing leftover chaos: %v", err)
	}
	waitForRollout(t)
	leaderTerms(t)
	before := latestConfig(t)
	groupsBefore := dataGroups(t)
	newGroup := groupsBefore[len(groupsBefore)-1] + 1

	store := kvclient.NewRemoteStore([]string{clientAddress})
	defer store.Close()
	acknowledged := map[string]string{}
	writeKeys(t, store, fmt.Sprintf("moved-%d", time.Now().UnixNano()), movedMarkerKeys, acknowledged)
	if len(acknowledged) != movedMarkerKeys {
		t.Fatalf("only %d of %d marker writes acknowledged", len(acknowledged), movedMarkerKeys)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	recorder := linearizability.NewRecorder()
	workload := linearizability.KVWorkload{Keys: moveKeys, KeyPrefix: fmt.Sprintf("move-%d-", time.Now().UnixNano()), Pause: chaosPause}
	var clients sync.WaitGroup
	for clientNumber := range moveClients {
		client := kvclient.NewRemoteStore([]string{clientAddress})
		clients.Add(1)
		go func() {
			defer clients.Done()
			defer client.Close()
			linearizability.RunKVWorkload(ctx, clientNumber, client, workload, recorder)
		}()
	}

	time.Sleep(addGroupAfter)
	addStarted := time.Now()
	addGroup(t)
	t.Logf("make add-group took %v", time.Since(addStarted).Round(time.Second))
	after := waitForMove(t, newGroup)
	moveTook := time.Since(addStarted)
	time.Sleep(workloadAfterMove)
	cancel()
	clients.Wait()

	history := recorder.History()
	unknown := 0
	for _, operation := range history {
		if operation.Return == linearizability.UnknownReturn {
			unknown++
		}
	}
	result := linearizability.Check(linearizability.KVModel, history, 2*time.Minute)
	newShards := ownedShards(after, newGroup)
	moved := 0
	for shard := range shardctrl.NumShards {
		if before.Shards[shard] != after.Shards[shard] {
			moved++
		}
	}
	t.Logf("groups %v -> %v; config %d -> %d; %d shards moved, group %d owns %v; make add-group to settled in %v; %d operations (%d writes with unknown outcome); checker: %v",
		groupsBefore, after.GroupIDs(), before.Num, after.Num, moved, newGroup, newShards, moveTook.Round(time.Second), len(history), unknown, result)

	if result != linearizability.Ok {
		t.Errorf("history is %v; saved to %s", result, saveChaosHistory(t, history))
	}
	if len(history) < minimumMoveHistory {
		t.Errorf("only %d operations finished, want at least %d", len(history), minimumMoveHistory)
	}
	if after.Num <= before.Num || len(newShards) == 0 {
		t.Fatalf("config %d -> %d, new group owns %v: nothing moved", before.Num, after.Num, newShards)
	}

	leader, _ := groupLeader(newGroup)
	direct := portForward(t, leader, 18001)
	servedByNewGroup := 0
	for key, want := range acknowledged {
		if !slices.Contains(newShards, shardctrl.ShardOf([]byte(key))) {
			continue
		}
		status, body := getWithoutForwarding(t, direct, key)
		if status != http.StatusOK || body != want {
			t.Errorf("%s on %s itself: %d %q, want 200 %q", key, leader, status, body, want)
		}
		servedByNewGroup++
	}
	t.Logf("%d of %d marker keys live in the new group's shards; %s served each one itself", servedByNewGroup, len(acknowledged), leader)
	if servedByNewGroup == 0 {
		t.Error("no marker key landed in the new group's shards")
	}
	expectAll(t, store, acknowledged)
}
