//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvraft"
)

const (
	kubeContext   = "kind-yad"
	clientAddress = "127.0.0.1:8080"
	podCount      = 3
)

func kubectl(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := exec.Command("kubectl", append([]string{"--context", kubeContext}, arguments...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl %s: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return string(output)
}

func podStatus(podName string) (kvraft.Status, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "1", "localhost:8000/status").Output()
	if err != nil {
		return kvraft.Status{}, err
	}
	var status kvraft.Status
	err = json.Unmarshal(output, &status)
	return status, err
}

func waitForOneLeader(t *testing.T, minimumTerm int) (leaderPod string, term int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		leaderTerm := 0
		for index := range podCount {
			podName := fmt.Sprintf("yad-%d", index)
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
	t.Fatalf("no single leader with term >= %d within 60s", minimumTerm)
	return "", 0
}

func waitForRollout(t *testing.T) {
	t.Helper()
	kubectl(t, "rollout", "status", "statefulset/yad", "--timeout=180s")
}

func writeKeys(t *testing.T, store *kvraft.RemoteStore, prefix string, count int, acknowledged map[string]string) {
	t.Helper()
	for index := range count {
		key := fmt.Sprintf("%s-%d", prefix, index)
		value := fmt.Sprintf("value-%d-%d", index, time.Now().UnixNano())
		if err := store.Put([]byte(key), []byte(value)); err == nil {
			acknowledged[key] = value
		}
	}
}

func expectAll(t *testing.T, store *kvraft.RemoteStore, acknowledged map[string]string) {
	t.Helper()
	for key, want := range acknowledged {
		got, err := store.Get([]byte(key))
		if err != nil || string(got) != want {
			t.Errorf("key %s: got %q, %v; want %q (it was acknowledged)", key, got, err, want)
		}
	}
}

func TestE2ELeaderPodDeleted(t *testing.T) {
	store := kvraft.NewRemoteStore([]string{clientAddress})
	acknowledged := map[string]string{}
	oldLeader, oldTerm := waitForOneLeader(t, 1)

	writeKeys(t, store, "before", 100, acknowledged)
	if len(acknowledged) != 100 {
		t.Fatalf("only %d of 100 writes acknowledged before any failure", len(acknowledged))
	}

	kubectl(t, "delete", "pod", oldLeader, "--wait=false")
	writeKeys(t, store, "during", 100, acknowledged)
	waitForRollout(t)

	newLeader, newTerm := waitForOneLeader(t, oldTerm+1)
	t.Logf("leader %s (term %d) deleted; now %s leads in term %d; %d writes acknowledged", oldLeader, oldTerm, newLeader, newTerm, len(acknowledged))
	expectAll(t, store, acknowledged)
}

func TestE2ERestartAll(t *testing.T) {
	store := kvraft.NewRemoteStore([]string{clientAddress})
	acknowledged := map[string]string{}
	waitForOneLeader(t, 1)
	writeKeys(t, store, "restart", 50, acknowledged)

	kubectl(t, "rollout", "restart", "statefulset/yad")
	waitForRollout(t)
	waitForOneLeader(t, 1)

	expectAll(t, store, acknowledged)
	if len(acknowledged) != 50 {
		t.Fatalf("only %d of 50 writes acknowledged before the restart", len(acknowledged))
	}
}
