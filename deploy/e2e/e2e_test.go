//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
)

const (
	kubeContext      = "kind-yad"
	clientAddress    = "127.0.0.1:8080"
	replicasPerGroup = 3
	controllerGroup  = 0
)

func kubectl(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := exec.Command("kubectl", append([]string{"--context", kubeContext}, arguments...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl %s: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return string(output)
}

func podStatus(podName string) (kvhttp.Status, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "1", "localhost:8000/status").Output()
	if err != nil {
		return kvhttp.Status{}, err
	}
	var status kvhttp.Status
	err = json.Unmarshal(output, &status)
	return status, err
}

func dataGroups(t *testing.T) []int {
	t.Helper()
	output := kubectl(t, "get", "statefulsets", "-l", "yad/role=data", "-o", "jsonpath={.items[*].metadata.labels['yad/group']}")
	var groups []int
	for _, field := range strings.Fields(output) {
		group, err := strconv.Atoi(field)
		if err != nil {
			t.Fatalf("statefulset label yad/group=%q", field)
		}
		groups = append(groups, group)
	}
	slices.Sort(groups)
	if len(groups) == 0 {
		t.Fatal("no YAD data groups in the cluster")
	}
	return groups
}

func groupPods(group int) []string {
	var pods []string
	for index := range replicasPerGroup {
		if group == controllerGroup {
			pods = append(pods, fmt.Sprintf("yad-ctrl-%d", index))
		} else {
			pods = append(pods, fmt.Sprintf("yad-g%d-%d", group, index))
		}
	}
	return pods
}

func allPods(t *testing.T) []string {
	t.Helper()
	pods := groupPods(controllerGroup)
	for _, group := range dataGroups(t) {
		pods = append(pods, groupPods(group)...)
	}
	return pods
}

func groupLeader(group int) (string, kvhttp.Status) {
	for _, podName := range groupPods(group) {
		if status, err := podStatus(podName); err == nil && status.Leader {
			return podName, status
		}
	}
	return "", kvhttp.Status{}
}

func waitForGroupLeader(t *testing.T, group, minimumTerm int) (leaderPod string, term int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		leaderTerm := 0
		for _, podName := range groupPods(group) {
			status, err := podStatus(podName)
			if err == nil && status.Leader {
				leaders = append(leaders, podName)
				leaderTerm = status.Term
			}
		}
		if len(leaders) == 1 && leaderTerm >= minimumTerm {
			return leaders[0], leaderTerm
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("group %d: no single leader with term >= %d within 60s", group, minimumTerm)
	return "", 0
}

func leaderTerms(t *testing.T) map[int]int {
	t.Helper()
	terms := map[int]int{}
	for _, group := range append([]int{controllerGroup}, dataGroups(t)...) {
		_, terms[group] = waitForGroupLeader(t, group, 1)
	}
	return terms
}

func waitForRollout(t *testing.T) {
	t.Helper()
	for _, name := range strings.Fields(kubectl(t, "get", "statefulsets", "-l", "app.kubernetes.io/name=yad", "-o", "name")) {
		kubectl(t, "rollout", "status", name, "--timeout=180s")
	}
}

func writeKeys(t *testing.T, store *kvclient.RemoteStore, prefix string, count int, acknowledged map[string]string) {
	t.Helper()
	for index := range count {
		key := fmt.Sprintf("%s-%d", prefix, index)
		value := fmt.Sprintf("value-%d-%d", index, time.Now().UnixNano())
		if err := store.Put([]byte(key), []byte(value)); err == nil {
			acknowledged[key] = value
		}
	}
}

func expectAll(t *testing.T, store *kvclient.RemoteStore, acknowledged map[string]string) {
	t.Helper()
	for key, want := range acknowledged {
		got, err := store.Get([]byte(key))
		if err != nil || string(got) != want {
			t.Errorf("key %s: got %q, %v; want %q (it was acknowledged)", key, got, err, want)
		}
	}
}

func TestE2ELeaderPodDeleted(t *testing.T) {
	store := kvclient.NewRemoteStore([]string{clientAddress})
	acknowledged := map[string]string{}
	oldLeader, oldTerm := waitForGroupLeader(t, 1, 1)

	writeKeys(t, store, "before", 100, acknowledged)
	if len(acknowledged) != 100 {
		t.Fatalf("only %d of 100 writes acknowledged before any failure", len(acknowledged))
	}

	kubectl(t, "delete", "pod", oldLeader, "--wait=false")
	writeKeys(t, store, "during", 100, acknowledged)
	waitForRollout(t)

	newLeader, newTerm := waitForGroupLeader(t, 1, oldTerm+1)
	t.Logf("leader %s (term %d) deleted; now %s leads in term %d; %d writes acknowledged", oldLeader, oldTerm, newLeader, newTerm, len(acknowledged))
	expectAll(t, store, acknowledged)
}

func TestE2ERestartAll(t *testing.T) {
	store := kvclient.NewRemoteStore([]string{clientAddress})
	acknowledged := map[string]string{}
	leaderTerms(t)
	writeKeys(t, store, "restart", 50, acknowledged)

	kubectl(t, "rollout", "restart", "statefulset", "-l", "app.kubernetes.io/name=yad")
	waitForRollout(t)
	leaderTerms(t)

	expectAll(t, store, acknowledged)
	if len(acknowledged) != 50 {
		t.Fatalf("only %d of 50 writes acknowledged before the restart", len(acknowledged))
	}
}
