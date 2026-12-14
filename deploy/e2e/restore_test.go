//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/objectstore"
)

const (
	flociHostEndpoint = "http://127.0.0.1:4566"
	snapshotBucket    = "yad-snapshots"
)

func envFileValue(name string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	file, err := os.Open("../../.env")
	if err != nil {
		return ""
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if value, found := strings.CutPrefix(strings.TrimSpace(scanner.Text()), name+"="); found {
			return strings.Trim(value, `"'`)
		}
	}
	return ""
}

func snapshotBucketClient(t *testing.T) *objectstore.Client {
	t.Helper()
	credentials := objectstore.Credentials{AccessKeyID: envFileValue("FLOCI_ACCESS_KEY_ID"), SecretAccessKey: envFileValue("FLOCI_SECRET_ACCESS_KEY")}
	if credentials.AccessKeyID == "" || credentials.SecretAccessKey == "" {
		t.Fatal("FLOCI_ACCESS_KEY_ID / FLOCI_SECRET_ACCESS_KEY not in the environment or .env")
	}
	return objectstore.New(objectstore.Config{Endpoint: flociHostEndpoint, Region: "us-east-1", Bucket: snapshotBucket, Credentials: credentials})
}

func podMetric(podName, metricName string) (float64, bool) {
	output, err := exec.Command("kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "localhost:8000/metrics").Output()
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(output), "\n") {
		if !strings.HasPrefix(line, metricName+" ") && !strings.HasPrefix(line, metricName+"{") {
			continue
		}
		parsed, err := strconv.ParseFloat(line[strings.LastIndex(line, " ")+1:], 64)
		return parsed, err == nil
	}
	return 0, false
}

func waitForPodMetric(t *testing.T, podName, metricName string, limit time.Duration, condition func(float64) bool) float64 {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if value, found := podMetric(podName, metricName); found && condition(value) {
			return value
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s: %s not as expected within %v", podName, metricName, limit)
	return 0
}

func claimUID(podName string) string {
	output, err := exec.Command("kubectl", "--context", kubeContext, "get", "pvc", "data-"+podName, "-o", "jsonpath={.metadata.uid}").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(output))
}

func podPhase(podName string) string {
	output, _ := exec.Command("kubectl", "--context", kubeContext, "get", "pod", podName, "-o", "jsonpath={.status.phase}").Output()
	return strings.TrimSpace(string(output))
}

func waitForSnapshotObject(t *testing.T, client *objectstore.Client) []string {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		current, _, err := backup.ReadCurrent(context.Background(), client)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		keys, err := client.List(context.Background(), current.Prefix()+"groups/1/snapshots/")
		if err == nil && len(keys) > 0 {
			return keys
		}
		time.Sleep(time.Second)
	}
	t.Fatal("no group 1 snapshot object in S3 within 90s")
	return nil
}

func wipePodAndDisk(t *testing.T, podName string) {
	t.Helper()
	oldClaim := claimUID(podName)
	kubectl(t, "delete", "pvc", "data-"+podName, "--wait=false")
	kubectl(t, "delete", "pod", podName, "--wait=true")

	deadline := time.Now().Add(3 * time.Minute)
	lastRedelete := time.Now()
	for time.Now().Before(deadline) {
		newClaim := claimUID(podName)
		if newClaim != "" && newClaim != oldClaim && podPhase(podName) == "Running" {
			t.Logf("%s recreated on a new disk (PVC %s -> %s)", podName, oldClaim, newClaim)
			return
		}
		if podPhase(podName) == "Pending" && time.Since(lastRedelete) > 20*time.Second {
			exec.Command("kubectl", "--context", kubeContext, "delete", "pod", podName, "--wait=false").Run()
			lastRedelete = time.Now()
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("%s did not come back on a new PVC within 3 minutes", podName)
}

func portForward(t *testing.T, podName string, localPort int) string {
	t.Helper()
	command := exec.Command("kubectl", "--context", kubeContext, "port-forward", "pod/"+podName, fmt.Sprintf("%d:8000", localPort))
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		command.Process.Kill()
		command.Wait()
	})
	address := fmt.Sprintf("localhost:%d", localPort)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if response, err := http.Get("http://" + address + "/status"); err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return address
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("port-forward to %s did not come up", podName)
	return ""
}

func TestE2EWipedNodeRestoresFromS3(t *testing.T) {
	bucket := snapshotBucketClient(t)
	store := kvclient.NewRemoteStore([]string{clientAddress})
	acknowledged := map[string]string{}
	leader, _ := waitForGroupLeader(t, 1, 1)
	wiped := fmt.Sprintf("yad-g1-%d", (int(leader[len(leader)-1]-'0')+1)%replicasPerGroup)

	padding := strings.Repeat("x", 1024)
	for index := range 800 {
		key := fmt.Sprintf("restore-%d", index)
		value := fmt.Sprintf("%d-%d-%s", index, time.Now().UnixNano(), padding)
		if err := store.Put([]byte(key), []byte(value)); err == nil {
			acknowledged[key] = value
		}
	}
	if len(acknowledged) != 800 {
		t.Fatalf("only %d of 800 writes acknowledged", len(acknowledged))
	}
	keys := waitForSnapshotObject(t, bucket)
	t.Logf("%d snapshot objects in S3, e.g. %s", len(keys), keys[len(keys)-1])

	started := time.Now()
	wipePodAndDisk(t, wiped)
	restoredIndex := waitForPodMetric(t, wiped, "yad_snapshot_restored_index", 2*time.Minute, func(value float64) bool { return value > 0 })

	leader, _ = waitForGroupLeader(t, 1, 1)
	leaderCommit, _ := podMetric(leader, "yad_raft_commit_index")
	waitForPodMetric(t, wiped, "yad_raft_last_applied", time.Minute, func(value float64) bool { return value >= leaderCommit })
	t.Logf("%s wiped; restored from S3 at index %.0f; caught up to the leader's commit index %.0f in %v", wiped, restoredIndex, leaderCommit, time.Since(started).Round(time.Second))

	throughWiped := kvclient.NewRemoteStore([]string{portForward(t, wiped, 18000)})
	expectAll(t, throughWiped, acknowledged)
}
