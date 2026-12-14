//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/metrics"
)

const (
	readsDuration       = 45 * time.Second
	readsKeys           = 8
	latencyReadsPerPath = 300
)

var readModes = []string{kvraft.ReadLog, kvraft.ReadIndexed, kvraft.ReadLease, kvraft.ReadFollower}

func podReads(podName string) (map[string]float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "2", "localhost:8000/metrics").Output()
	if err != nil {
		return nil, err
	}
	reads := map[string]float64{}
	scanner := bufio.NewScanner(strings.NewReader(string(output)))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "yad_reads_total{") || !strings.Contains(line, `operation="get"`) {
			continue
		}
		labels, value, _ := strings.Cut(line, "} ")
		_, path, _ := strings.Cut(labels, `path="`)
		count, _ := strconv.ParseFloat(value, 64)
		reads[strings.TrimSuffix(path, `"`)] += count
	}
	return reads, scanner.Err()
}

type modeReader struct {
	*kvclient.RemoteStore
	served *atomic.Int64
}

func (reader modeReader) Get(key []byte) ([]byte, error) {
	value, err := reader.RemoteStore.Get(key)
	if err == nil || errors.Is(err, kv.ErrNotFound) {
		reader.served.Add(1)
	}
	return value, err
}

func TestE2EReadsSpreadAcrossPodsUnderChaos(t *testing.T) {
	if err := stopChaos(); err != nil {
		t.Fatalf("removing leftover chaos: %v", err)
	}
	t.Cleanup(func() { stopChaos() })
	waitForRollout(t)
	groups := dataGroups(t)
	before := map[string]map[string]float64{}
	for _, group := range groups {
		for _, podName := range groupPods(group) {
			before[podName], _ = podReads(podName)
		}
	}

	kubectl(t, "apply", "-f", "../chaos/network-partition.yaml", "-f", "../chaos/network-delay.yaml")
	ctx, cancel := context.WithTimeout(context.Background(), readsDuration)
	defer cancel()
	recorder := linearizability.NewRecorder()
	workload := linearizability.KVWorkload{Keys: readsKeys, KeyPrefix: fmt.Sprintf("reads-%d-", time.Now().UnixNano()), Pause: chaosPause}
	served := make([]atomic.Int64, len(readModes))
	var clients sync.WaitGroup
	for clientNumber := range 2 * len(readModes) {
		choice := clientNumber % len(readModes)
		store := kvclient.NewRemoteStore([]string{clientAddress})
		store.ReadMode = readModes[choice]
		clients.Add(1)
		go func() {
			defer clients.Done()
			defer store.Close()
			linearizability.RunKVWorkload(ctx, clientNumber, modeReader{RemoteStore: store, served: &served[choice]}, workload, recorder)
		}()
	}
	killedLeaders := killLeaders(ctx, t, groups)
	clients.Wait()
	partitions, _ := injectedPartitions([]byte(kubectl(t, "get", "networkchaos", "-n", "default", "-o", "json")))
	if err := stopChaos(); err != nil {
		t.Fatalf("stopping chaos: %v", err)
	}
	waitForRollout(t)

	history := recorder.History()
	result := linearizability.Check(linearizability.KVModel, history, 2*time.Minute)
	t.Logf("%d operations, %d leader kills %v, %d partitions injected; reads answered: log %d, readindex %d, lease %d, follower %d; checker: %v",
		len(history), len(killedLeaders), killedLeaders, partitions, served[0].Load(), served[1].Load(), served[2].Load(), served[3].Load(), result)
	if result != linearizability.Ok {
		t.Errorf("history is %v; saved to %s", result, saveChaosHistory(t, history))
	}

	podsWithFollowerReads := 0
	for _, group := range groups {
		var line []string
		for _, podName := range groupPods(group) {
			after, err := podReads(podName)
			if err != nil {
				line = append(line, podName+" ?")
				continue
			}
			delta := map[string]float64{}
			for path, count := range after {
				delta[path] = count - before[podName][path]
				if delta[path] < 0 {
					delta[path] = count
				}
			}
			if delta["follower"] > 0 {
				podsWithFollowerReads++
			}
			paths := make([]string, 0, len(delta))
			for path := range delta {
				paths = append(paths, path)
			}
			slices.Sort(paths)
			var parts []string
			for _, path := range paths {
				parts = append(parts, fmt.Sprintf("%s %.0f", path, delta[path]))
			}
			line = append(line, podName+": "+strings.Join(parts, ", "))
		}
		t.Logf("group %d reads served: %s", group, strings.Join(line, " | "))
	}
	if podsWithFollowerReads < 2 {
		t.Errorf("only %d pods served follower reads: the reads were not spread", podsWithFollowerReads)
	}
}

func podMetricsText(podName string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "2", "localhost:8000/metrics").Output()
	return string(output), err
}

func servedReadTotals(t *testing.T, groups []int) map[string][2]float64 {
	t.Helper()
	totals := map[string][2]float64{}
	for _, group := range groups {
		for _, podName := range groupPods(group) {
			text, err := podMetricsText(podName)
			if err != nil {
				continue
			}
			for _, line := range strings.Split(text, "\n") {
				labels, value, found := strings.Cut(line, "} ")
				if !found {
					continue
				}
				_, path, _ := strings.Cut(labels, `path="`)
				path = strings.TrimSuffix(path, `"`)
				number, _ := strconv.ParseFloat(strings.TrimSpace(value), 64)
				total := totals[path]
				switch {
				case strings.HasPrefix(line, "yad_read_duration_seconds_sum{"):
					total[0] += number
				case strings.HasPrefix(line, "yad_read_duration_seconds_count{"):
					total[1] += number
				default:
					continue
				}
				totals[path] = total
			}
		}
	}
	return totals
}

func timeReadsByPath(t *testing.T, key []byte, label string) {
	t.Helper()
	groups := dataGroups(t)
	for _, mode := range readModes {
		store := kvclient.NewRemoteStore([]string{clientAddress})
		store.ReadMode = mode
		before := servedReadTotals(t, groups)
		var latencies metrics.Histogram
		for range latencyReadsPerPath {
			started := time.Now()
			if _, err := store.Get(key); err != nil {
				t.Fatalf("%s read: %v", mode, err)
			}
			latencies.Record(time.Since(started))
		}
		store.Close()
		after := servedReadTotals(t, groups)
		servedMean := time.Duration(0)
		path := mode
		if mode == kvraft.ReadFollower {
			path = "follower"
		}
		if count := after[path][1] - before[path][1]; count > 0 {
			servedMean = time.Duration((after[path][0] - before[path][0]) / count * float64(time.Second))
		}
		t.Logf("%s %-10s %d reads through %s: client p50 %v, p90 %v, p99 %v; served-side mean (%s path only) %v", label, mode, latencyReadsPerPath, clientAddress,
			latencies.Percentile(50).Round(10*time.Microsecond), latencies.Percentile(90).Round(10*time.Microsecond), latencies.Percentile(99).Round(10*time.Microsecond),
			path, servedMean.Round(time.Microsecond))
	}
}

func TestE2EReadLatencyByPath(t *testing.T) {
	waitForRollout(t)
	key := []byte(fmt.Sprintf("latency-%d", time.Now().UnixNano()))
	writer := kvclient.NewRemoteStore([]string{clientAddress})
	defer writer.Close()
	if err := writer.Put(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	timeReadsByPath(t, key, "idle:")

	ctx, stopWriting := context.WithCancel(context.Background())
	var writes atomic.Int64
	writing := make(chan struct{})
	go func() {
		defer close(writing)
		for ctx.Err() == nil {
			if writer.Put(key, []byte(strconv.FormatInt(writes.Load(), 10))) == nil {
				writes.Add(1)
			}
		}
	}()
	timeReadsByPath(t, key, "with a writer:")
	stopWriting()
	<-writing
	t.Logf("the writer committed %d writes to the same key meanwhile", writes.Load())
}
