package kvraft

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/linearizability"
)

const (
	nemesisClusterSize = 5
	nemesisClients     = 5
	nemesisKeys        = 5
	maxCrashed         = 2
)

type replicaReader struct {
	*Clerk
	read func(key []byte) ([]byte, error)
}

func (reader replicaReader) Get(key []byte) ([]byte, error) {
	return reader.read(key)
}

type nemesis struct {
	cluster     *testCluster
	crashed     map[int]bool
	log         []string
	killLeaders bool
}

type readPolicy func(cluster *testCluster, clerk *Clerk) func(key []byte) ([]byte, error)

func readThroughClerk(cluster *testCluster, clerk *Clerk) func(key []byte) ([]byte, error) {
	return clerk.Get
}

func readAnyReplica(cluster *testCluster, clerk *Clerk) func(key []byte) ([]byte, error) {
	return func(key []byte) ([]byte, error) {
		servers := cluster.currentServers()
		return servers[rand.IntN(len(servers))].Get(context.Background(), key)
	}
}

func (chaos *nemesis) wholeNetwork() {
	chaos.cluster.network.Partition(chaos.cluster.peers)
}

func (chaos *nemesis) randomPartition() {
	shuffled := append([]int(nil), chaos.cluster.peers...)
	rand.Shuffle(len(shuffled), func(first, second int) {
		shuffled[first], shuffled[second] = shuffled[second], shuffled[first]
	})
	splitAt := 1 + rand.IntN(len(shuffled)-1)
	chaos.cluster.network.Partition(shuffled[:splitAt], shuffled[splitAt:])
	chaos.log = append(chaos.log, fmt.Sprintf("partition %v | %v", shuffled[:splitAt], shuffled[splitAt:]))
}

func (chaos *nemesis) crashRandom() {
	if len(chaos.crashed) >= maxCrashed {
		return
	}
	victim := chaos.cluster.peers[rand.IntN(len(chaos.cluster.peers))]
	if chaos.crashed[victim] {
		return
	}
	chaos.cluster.crash(victim)
	chaos.crashed[victim] = true
	chaos.log = append(chaos.log, fmt.Sprintf("crash %d", victim))
}

func (chaos *nemesis) crashLeader() {
	if len(chaos.crashed) >= maxCrashed {
		return
	}
	newestTerm, leaderID := -1, -1
	for _, id := range chaos.cluster.peers {
		chaos.cluster.mu.Lock()
		node := chaos.cluster.nodes[id]
		chaos.cluster.mu.Unlock()
		if term, isLeader := node.State(); isLeader && !chaos.crashed[id] && term > newestTerm {
			newestTerm, leaderID = term, id
		}
	}
	if leaderID < 0 {
		return
	}
	chaos.cluster.crash(leaderID)
	chaos.crashed[leaderID] = true
	chaos.log = append(chaos.log, fmt.Sprintf("crash leader %d", leaderID))
}

func (chaos *nemesis) restartCrashed() {
	for id := range chaos.crashed {
		chaos.cluster.restart(id)
		chaos.log = append(chaos.log, fmt.Sprintf("restart %d", id))
	}
	chaos.crashed = map[int]bool{}
}

func (chaos *nemesis) run(stop <-chan struct{}) {
	for {
		pause := time.Duration(300+rand.IntN(500)) * time.Millisecond
		select {
		case <-stop:
			chaos.restartCrashed()
			chaos.wholeNetwork()
			return
		case <-time.After(pause):
		}
		actions := 4
		if chaos.killLeaders {
			actions = 5
		}
		switch rand.IntN(actions) {
		case 4:
			chaos.crashLeader()
		case 0:
			chaos.randomPartition()
		case 1:
			chaos.wholeNetwork()
			chaos.log = append(chaos.log, "heal")
		case 2:
			chaos.crashRandom()
		case 3:
			chaos.restartCrashed()
		}
	}
}

func runNemesisWorkload(t *testing.T, options ServerOptions, reads readPolicy, duration time.Duration) ([]linearizability.Operation, []string) {
	return runNemesisWorkloadWith(t, options, reads, false, duration)
}

func runNemesisWorkloadWith(t *testing.T, options ServerOptions, reads readPolicy, killLeaders bool, duration time.Duration) ([]linearizability.Operation, []string) {
	t.Helper()
	cluster := newTestClusterFull(t, nemesisClusterSize, options, true)
	recorder := linearizability.NewRecorder()
	chaos := &nemesis{cluster: cluster, crashed: map[int]bool{}, killLeaders: killLeaders}

	clientsCtx, stopClients := context.WithCancel(context.Background())
	stopNemesis := make(chan struct{})
	nemesisDone := make(chan struct{})
	var clients sync.WaitGroup
	for clientNumber := range nemesisClients {
		clients.Add(1)
		go func() {
			defer clients.Done()
			clerk := NewClerk(cluster.currentServers)
			client := replicaReader{Clerk: clerk, read: reads(cluster, clerk)}
			linearizability.RunKVWorkload(clientsCtx, clientNumber, client, linearizability.KVWorkload{Keys: nemesisKeys}, recorder)
		}()
	}
	go func() {
		defer close(nemesisDone)
		chaos.run(stopNemesis)
	}()

	time.Sleep(duration)
	close(stopNemesis)
	<-nemesisDone
	stopClients()
	clients.Wait()
	return recorder.History(), chaos.log
}

func nemesisDuration() time.Duration {
	if testing.Short() {
		return 4 * time.Second
	}
	return 10 * time.Second
}

func saveHistory(t *testing.T, history []linearizability.Operation, events []string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "history.json")
	encoded, err := json.MarshalIndent(map[string]any{"nemesis": events, "operations": history}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLinearizableUnderFaults(t *testing.T) {
	history, events := runNemesisWorkload(t, ServerOptions{MaxRaftStateBytes: 1000}, readThroughClerk, nemesisDuration())
	if len(history) < 20 {
		t.Fatalf("only %d operations finished: the cluster made almost no progress", len(history))
	}
	result := linearizability.Check(linearizability.KVModel, history, 10*time.Second)
	t.Logf("%d operations, %d nemesis events, result %v", len(history), len(events), result)
	if result != linearizability.Ok {
		t.Fatalf("history is %v; saved to %s", result, saveHistory(t, history, events))
	}
}

func TestCheckerCatchesBrokenServer(t *testing.T) {
	options := ServerOptions{MaxRaftStateBytes: 1000, unsafeLocalReads: true}
	for attempt := 1; attempt <= 5; attempt++ {
		history, _ := runNemesisWorkload(t, options, readAnyReplica, 2*time.Second)
		result := linearizability.Check(linearizability.KVModel, history, 10*time.Second)
		t.Logf("attempt %d: %d operations, result %v", attempt, len(history), result)
		if result == linearizability.Illegal {
			return
		}
	}
	t.Fatal("reads served from the local store never produced an illegal history: the nemesis test cannot catch stale reads")
}
