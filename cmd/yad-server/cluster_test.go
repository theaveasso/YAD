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

	"github.com/theaveasso/YAD/internal/kvraft"
)

type clusterProcess struct {
	command  *exec.Cmd
	httpAddr string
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
	binary := buildServer(t)
	addresses := freeAddresses(t, size*2)
	raftAddresses, httpAddresses := addresses[:size], addresses[size:]

	var processes []*clusterProcess
	for id := range size {
		command := exec.Command(binary,
			"--id", fmt.Sprint(id),
			"--peers", joinAddresses(raftAddresses),
			"--peer-http", joinAddresses(httpAddresses),
			"--dir", t.TempDir(),
		)
		command.Stdout, command.Stderr = os.Stderr, os.Stderr
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		processes = append(processes, &clusterProcess{command: command, httpAddr: httpAddresses[id]})
	}
	t.Cleanup(func() {
		for _, process := range processes {
			if process.command.ProcessState == nil {
				process.command.Process.Kill()
				process.command.Wait()
			}
		}
	})
	return processes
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
	client := kvraft.NewRemoteStore(httpAddresses)
	for number := range 100 {
		if err := client.Put([]byte(fmt.Sprintf("key-%03d", number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatalf("put %d: %v", number, err)
		}
	}

	killedAt := time.Now()
	processes[oldLeader].command.Process.Kill()
	processes[oldLeader].command.Wait()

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
