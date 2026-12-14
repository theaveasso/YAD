package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
)

type clusterProcess struct {
	command     *exec.Cmd
	arguments   []string
	environment []string
	binary      string
	httpAddr    string
	dataDir     string
}

func freeAddresses(t *testing.T, count int) []string {
	t.Helper()
	var addresses []string
	var listeners []net.Listener
	for range count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		addresses = append(addresses, listener.Addr().String())
	}
	for _, listener := range listeners {
		listener.Close()
	}
	return addresses
}

func buildServer(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "yad-server")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}
	return binary
}

func joinAddresses(addresses []string) string {
	var pairs []string
	for id, address := range addresses {
		pairs = append(pairs, fmt.Sprintf("%d=%s", id, address))
	}
	return strings.Join(pairs, ",")
}

func startCluster(t *testing.T, size int) []*clusterProcess {
	t.Helper()
	return startClusterWith(t, size, nil, nil)
}

func startClusterWith(t *testing.T, size int, extraArguments, environment []string) []*clusterProcess {
	t.Helper()
	binary := buildServer(t)
	addresses := freeAddresses(t, size*2)
	raftAddresses, httpAddresses := addresses[:size], addresses[size:]

	var processes []*clusterProcess
	for id := range size {
		dataDir := t.TempDir()
		process := &clusterProcess{
			binary:      binary,
			httpAddr:    httpAddresses[id],
			dataDir:     dataDir,
			environment: environment,
			arguments: append([]string{
				"--id", fmt.Sprint(id),
				"--peers", joinAddresses(raftAddresses),
				"--peer-http", joinAddresses(httpAddresses),
				"--dir", dataDir,
				"--max-raft-state", "4096",
			}, extraArguments...),
		}
		process.start(t)
		processes = append(processes, process)
	}
	t.Cleanup(func() {
		for _, process := range processes {
			process.kill()
		}
	})
	return processes
}

func (process *clusterProcess) start(t *testing.T) {
	t.Helper()
	process.command = exec.Command(process.binary, process.arguments...)
	process.command.Env = append(os.Environ(), process.environment...)
	process.command.Stdout, process.command.Stderr = os.Stderr, os.Stderr
	if err := process.command.Start(); err != nil {
		t.Fatal(err)
	}
}

func (process *clusterProcess) kill() {
	if process.command.ProcessState == nil {
		process.command.Process.Kill()
		process.command.Wait()
	}
}

func status(address string) (kvraft.Status, error) {
	var nodeStatus kvraft.Status
	client := http.Client{Timeout: 300 * time.Millisecond}
	response, err := client.Get("http://" + address + "/status")
	if err != nil {
		return nodeStatus, err
	}
	defer response.Body.Close()
	err = json.NewDecoder(response.Body).Decode(&nodeStatus)
	return nodeStatus, err
}

func waitForLeader(t *testing.T, processes []*clusterProcess, skip int) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, process := range processes {
			if id == skip {
				continue
			}
			if nodeStatus, err := status(process.httpAddr); err == nil && nodeStatus.Leader {
				return id
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("no leader within 5s")
	return -1
}

func TestClusterKillLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 3 server processes")
	}
	processes := startCluster(t, 3)
	var httpAddresses []string
	for _, process := range processes {
		httpAddresses = append(httpAddresses, process.httpAddr)
	}

	oldLeader := waitForLeader(t, processes, -1)
	client := kvclient.NewRemoteStore(httpAddresses)
	for number := range 100 {
		if err := client.Put([]byte(fmt.Sprintf("key-%03d", number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatalf("put %d: %v", number, err)
		}
	}

	killedAt := time.Now()
	processes[oldLeader].kill()

	newLeader := waitForLeader(t, processes, oldLeader)
	t.Logf("leader %d killed, node %d elected after %v", oldLeader, newLeader, time.Since(killedAt).Round(time.Millisecond))

	for number := range 100 {
		value, err := client.Get([]byte(fmt.Sprintf("key-%03d", number)))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("after failover, key-%03d = %q, %v; want %q", number, value, err, fmt.Sprint(number))
		}
	}
	for number := 100; number < 110; number++ {
		if err := client.Put([]byte(fmt.Sprintf("key-%03d", number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatalf("put %d after failover: %v", number, err)
		}
	}
}

func httpAddressesOf(processes []*clusterProcess) []string {
	var addresses []string
	for _, process := range processes {
		addresses = append(addresses, process.httpAddr)
	}
	return addresses
}

func putNumbered(t *testing.T, client *kvclient.RemoteStore, prefix string, count int) {
	t.Helper()
	for number := range count {
		if err := client.Put([]byte(fmt.Sprintf("%s-%03d", prefix, number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatalf("put %s-%03d: %v", prefix, number, err)
		}
	}
}

func expectNumbered(t *testing.T, client *kvclient.RemoteStore, prefix string, count int) {
	t.Helper()
	for number := range count {
		key := fmt.Sprintf("%s-%03d", prefix, number)
		value, err := client.Get([]byte(key))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("%s = %q, %v; want %q", key, value, err, fmt.Sprint(number))
		}
	}
}

func TestClusterRestartFollower(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 3 server processes")
	}
	processes := startCluster(t, 3)
	leader := waitForLeader(t, processes, -1)
	follower := (leader + 1) % 3
	client := kvclient.NewRemoteStore(httpAddressesOf(processes))

	putNumbered(t, client, "before", 50)
	processes[follower].kill()
	putNumbered(t, client, "while-down", 100)
	processes[follower].start(t)

	survivors := []int{leader, (leader + 2) % 3}
	for _, id := range survivors {
		processes[id].kill()
	}
	for _, id := range survivors {
		processes[id].start(t)
	}
	waitForLeader(t, processes, -1)
	expectNumbered(t, client, "before", 50)
	expectNumbered(t, client, "while-down", 100)
}

func TestClusterRestartAll(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 3 server processes")
	}
	processes := startCluster(t, 3)
	waitForLeader(t, processes, -1)
	client := kvclient.NewRemoteStore(httpAddressesOf(processes))

	putNumbered(t, client, "key", 100)
	for _, process := range processes {
		process.kill()
	}
	for _, process := range processes {
		process.start(t)
	}
	waitForLeader(t, processes, -1)
	expectNumbered(t, client, "key", 100)
	putNumbered(t, client, "after", 10)
}
