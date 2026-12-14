//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/linearizability"
)

const (
	chaosSelector     = "app.kubernetes.io/part-of=yad-chaos"
	chaosDuration     = 60 * time.Second
	leaderKillEvery   = 20 * time.Second
	firstLeaderKill   = 10 * time.Second
	minimumPartitions = 2
	chaosClients      = 6
	chaosKeys         = 30
	chaosPause        = 10 * time.Millisecond
	minimumOperations = 500
)

func stopChaos() error {
	return exec.Command("kubectl", "--context", kubeContext, "delete", "schedule,podchaos,networkchaos", "-n", "default", "-l", chaosSelector, "--ignore-not-found").Run()
}

func chaosObjects(t *testing.T, kind string) int {
	t.Helper()
	output := kubectl(t, "get", kind, "-n", "default", "-o", "name")
	return len(strings.Fields(output))
}

func podUID(t *testing.T, podName string) string {
	t.Helper()
	return strings.TrimSpace(kubectl(t, "get", "pod", podName, "-o", "jsonpath={.metadata.uid}"))
}

func currentLeader(group int) string {
	leader, _ := groupLeader(group)
	return leader
}

func killPodWithChaosMesh(podName string) error {
	manifest := fmt.Sprintf(`apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: yad-leader-kill-%d
  namespace: default
  labels:
    app.kubernetes.io/part-of: yad-chaos
spec:
  action: pod-kill
  mode: all
  gracePeriod: 0
  selector:
    pods:
      default: [%s]
`, time.Now().UnixNano(), podName)
	command := exec.Command("kubectl", "--context", kubeContext, "apply", "-f", "-")
	command.Stdin = strings.NewReader(manifest)
	return command.Run()
}

func killLeaders(ctx context.Context, t *testing.T, groups []int) []string {
	var killed []string
	round := 0
	nextKill := time.NewTimer(firstLeaderKill)
	defer nextKill.Stop()
	for {
		select {
		case <-ctx.Done():
			return killed
		case <-nextKill.C:
			nextKill.Reset(leaderKillEvery)
		}
		group := groups[round%len(groups)]
		round++
		leader := currentLeader(group)
		for attempt := 0; leader == "" && attempt < 5 && ctx.Err() == nil; attempt++ {
			time.Sleep(time.Second)
			leader = currentLeader(group)
		}
		if leader == "" {
			t.Logf("%s: group %d has no leader to kill right now", time.Now().Format("15:04:05"), group)
			continue
		}
		if err := killPodWithChaosMesh(leader); err != nil {
			t.Logf("killing leader %s: %v", leader, err)
			continue
		}
		t.Logf("%s: Chaos Mesh killed the leader %s", time.Now().Format("15:04:05"), leader)
		killed = append(killed, leader)
	}
}

func saveChaosHistory(t *testing.T, history []linearizability.Operation) string {
	t.Helper()
	path := filepath.Join(os.TempDir(), fmt.Sprintf("yad-chaos-history-%d.json", time.Now().Unix()))
	encoded, err := json.Marshal(history)
	if err == nil {
		err = os.WriteFile(path, encoded, 0o644)
	}
	if err != nil {
		t.Logf("could not save the history: %v", err)
	}
	return path
}

func TestE2ELinearizableUnderChaos(t *testing.T) {
	if err := stopChaos(); err != nil {
		t.Fatalf("removing leftover chaos: %v", err)
	}
	t.Cleanup(func() { stopChaos() })
	waitForRollout(t)
	startTerms := leaderTerms(t)
	waitForPrometheusToScrapeYAD(t)
	uidsBefore := map[string]string{}
	for _, podName := range allPods(t) {
		uidsBefore[podName] = podUID(t, podName)
	}

	kubectl(t, "apply", "-f", "../chaos/")
	chaosStarted := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), chaosDuration)
	defer cancel()

	recorder := linearizability.NewRecorder()
	workload := linearizability.KVWorkload{Keys: chaosKeys, KeyPrefix: fmt.Sprintf("chaos-%d-", time.Now().UnixNano()), Pause: chaosPause}
	var clients sync.WaitGroup
	for clientNumber := range chaosClients {
		store := kvclient.NewRemoteStore([]string{clientAddress})
		clients.Add(1)
		go func() {
			defer clients.Done()
			defer store.Close()
			linearizability.RunKVWorkload(ctx, clientNumber, store, workload, recorder)
		}()
	}
	killedLeaders := killLeaders(ctx, t, append(dataGroups(t), controllerGroup))
	clients.Wait()
	chaosEnded := time.Now()

	partitions, err := injectedPartitions([]byte(kubectl(t, "get", "networkchaos", "-n", "default", "-o", "json")))
	if err != nil {
		t.Fatalf("reading NetworkChaos status: %v", err)
	}
	podKills := chaosObjects(t, "podchaos")
	if err := stopChaos(); err != nil {
		t.Fatalf("stopping chaos: %v", err)
	}
	waitForRollout(t)
	endTerms := leaderTerms(t)
	groupsWithNewTerm := 0
	for group, term := range endTerms {
		if term > startTerms[group] {
			groupsWithNewTerm++
		}
	}
	podsReplaced := 0
	for podName, uid := range uidsBefore {
		if podUID(t, podName) != uid {
			podsReplaced++
		}
	}

	history := recorder.History()
	unknown := 0
	for _, operation := range history {
		if operation.Return == linearizability.UnknownReturn {
			unknown++
		}
	}
	checkStarted := time.Now()
	result := linearizability.Check(linearizability.KVModel, history, 2*time.Minute)
	t.Logf("%d operations (%d writes with unknown outcome), %d leader kills %v, %d pods replaced, %d PodChaos objects, %d partitions injected, terms %v -> %v; checker: %v in %v",
		len(history), unknown, len(killedLeaders), killedLeaders, podsReplaced, podKills, partitions, startTerms, endTerms, result, time.Since(checkStarted).Round(time.Millisecond))

	if result != linearizability.Ok {
		t.Errorf("history is %v; saved to %s", result, saveChaosHistory(t, history))
	}
	if len(history) < minimumOperations {
		t.Errorf("only %d operations finished, want at least %d", len(history), minimumOperations)
	}
	if len(killedLeaders) < 2 || groupsWithNewTerm < 2 || podsReplaced < 1 || partitions < minimumPartitions {
		t.Errorf("chaos did too little: %d leader kills, %d pods replaced, %d partitions injected, %d groups with a new term", len(killedLeaders), podsReplaced, partitions, groupsWithNewTerm)
	}
	checkDashboard(t, chaosStarted, chaosEnded)
}
