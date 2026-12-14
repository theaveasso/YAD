package main

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/objectstore/s3fake"
)

func metricValue(address, name string) (float64, bool) {
	client := http.Client{Timeout: 300 * time.Millisecond}
	response, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		return 0, false
	}
	defer response.Body.Close()
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		if value, found := strings.CutPrefix(scanner.Text(), name+" "); found {
			parsed, err := strconv.ParseFloat(value, 64)
			return parsed, err == nil
		}
	}
	return 0, false
}

func waitForMetric(t *testing.T, address, name string, condition func(float64) bool, what string) float64 {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if value, found := metricValue(address, name); found && condition(value) {
			return value
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s: %s never satisfied: %s", address, name, what)
	return 0
}

func TestClusterWipedNodeRestoresFromS3(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 3 server processes")
	}
	fake := s3fake.New(fakeCredentials)
	fakeServer := httptest.NewServer(fake)
	defer fakeServer.Close()
	processes := startClusterWith(t, 3,
		[]string{"--s3-endpoint", fakeServer.URL, "--s3-bucket", "yad-snapshots", "--s3-region", "us-east-1"},
		[]string{"AWS_ACCESS_KEY_ID=" + fakeCredentials.AccessKeyID, "AWS_SECRET_ACCESS_KEY=" + fakeCredentials.SecretAccessKey},
	)
	leader := waitForLeader(t, processes, -1)
	wiped := (leader + 1) % 3
	client := kvclient.NewRemoteStore(httpAddressesOf(processes))
	putNumbered(t, client, "key", 300)

	waitForMetric(t, processes[wiped].httpAddr, `yad_snapshot_uploads_total{outcome="ok"}`, func(value float64) bool { return value >= 1 }, "at least one upload")
	if len(fake.Keys()) == 0 {
		t.Fatal("no snapshot object in the fake S3")
	}

	processes[wiped].kill()
	if err := os.RemoveAll(processes[wiped].dataDir); err != nil {
		t.Fatal(err)
	}
	putNumbered(t, client, "while-wiped", 50)
	processes[wiped].start(t)

	restoredIndex := waitForMetric(t, processes[wiped].httpAddr, "yad_snapshot_restored_index", func(value float64) bool { return value > 0 }, "restored from S3")
	leader = waitForLeader(t, processes, -1)
	leaderCommit, _ := metricValue(processes[leader].httpAddr, `yad_raft_commit_index{group="1"}`)
	waitForMetric(t, processes[wiped].httpAddr, `yad_raft_last_applied{group="1"}`, func(value float64) bool { return value >= leaderCommit }, "caught up with the leader")
	t.Logf("node %d wiped, restored from S3 at index %.0f, caught up to %.0f", wiped, restoredIndex, leaderCommit)

	wipedOnly := kvclient.NewRemoteStore([]string{processes[wiped].httpAddr})
	expectNumbered(t, wipedOnly, "key", 300)
	expectNumbered(t, wipedOnly, "while-wiped", 50)
}
