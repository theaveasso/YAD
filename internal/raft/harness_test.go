package raft

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

type testCluster struct {
	t       *testing.T
	network *Network
	nodes   []*Node

	mu      sync.Mutex
	applied [][]ApplyMsg
}

func newTestCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	cluster := &testCluster{t: t, network: NewNetwork(), applied: make([][]ApplyMsg, size)}
	var peers []int
	for id := range size {
		peers = append(peers, id)
	}
	for _, id := range peers {
		applyCh := make(chan ApplyMsg)
		node := NewNode(DefaultConfig(id, peers), cluster.network.TransportFor(id), applyCh)
		cluster.nodes = append(cluster.nodes, node)
		cluster.network.Register(id, node)
		go cluster.collect(id, applyCh, node.stopCh)
	}
	for _, node := range cluster.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			node.Stop()
		}
	})
	return cluster
}

func (cluster *testCluster) collect(id int, applyCh <-chan ApplyMsg, stopCh <-chan struct{}) {
	for {
		select {
		case <-stopCh:
			return
		case message := <-applyCh:
			cluster.mu.Lock()
			previous := len(cluster.applied[id])
			if message.Index != previous+1 {
				cluster.t.Errorf("node %d applied index %d after %d entries: out of order", id, message.Index, previous)
			}
			cluster.applied[id] = append(cluster.applied[id], message)
			cluster.mu.Unlock()
		}
	}
}

func (cluster *testCluster) connectedNodes() []int {
	var connected []int
	for id := range cluster.nodes {
		if cluster.network.IsConnected(id) {
			connected = append(connected, id)
		}
	}
	return connected
}

func (cluster *testCluster) checkOneLeader() int {
	cluster.t.Helper()
	for range 20 {
		time.Sleep(100 * time.Millisecond)
		leadersByTerm := map[int][]int{}
		for _, id := range cluster.connectedNodes() {
			if term, isLeader := cluster.nodes[id].State(); isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], id)
			}
		}
		newestTerm := -1
		for term, leaders := range leadersByTerm {
			if len(leaders) > 1 {
				cluster.t.Fatalf("term %d has %d leaders: %v", term, len(leaders), leaders)
			}
			newestTerm = max(newestTerm, term)
		}
		if newestTerm >= 0 {
			return leadersByTerm[newestTerm][0]
		}
	}
	cluster.t.Fatal("no leader elected within 2s")
	return -1
}

func (cluster *testCluster) checkNoLeader(among []int) {
	cluster.t.Helper()
	for _, id := range among {
		if _, isLeader := cluster.nodes[id].State(); isLeader {
			cluster.t.Fatalf("node %d is leader, expected no leader among %v", id, among)
		}
	}
}

func (cluster *testCluster) checkTermsAgree() int {
	cluster.t.Helper()
	agreedTerm := -1
	for _, id := range cluster.connectedNodes() {
		term, _ := cluster.nodes[id].State()
		if agreedTerm == -1 {
			agreedTerm = term
		} else if term != agreedTerm {
			cluster.t.Fatalf("connected nodes disagree on term: %d vs %d", agreedTerm, term)
		}
	}
	return agreedTerm
}

func (cluster *testCluster) committedCount(index int) (count int, command string) {
	cluster.t.Helper()
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	var agreedCommand []byte
	for id, messages := range cluster.applied {
		if index > len(messages) {
			continue
		}
		message := messages[index-1]
		if agreedCommand != nil && !bytes.Equal(agreedCommand, message.Command) {
			cluster.t.Fatalf("index %d: node %d applied %q, another node applied %q", index, id, message.Command, agreedCommand)
		}
		agreedCommand = message.Command
		count++
	}
	return count, string(agreedCommand)
}

func (cluster *testCluster) one(command string, expectedNodes int) int {
	cluster.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range cluster.connectedNodes() {
			index, _, isLeader := cluster.nodes[id].Propose([]byte(command))
			if !isLeader {
				continue
			}
			waitUntil := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitUntil) {
				count, appliedCommand := cluster.committedCount(index)
				if count >= expectedNodes && appliedCommand == command {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cluster.t.Fatalf("command %q was not committed on %d nodes within 5s", command, expectedNodes)
	return -1
}

func newUnstartedNode(id int, peers []int, logTerms ...int) *Node {
	node := NewNode(DefaultConfig(id, peers), nil, nil)
	for _, term := range logTerms {
		node.log = append(node.log, LogEntry{Term: term})
	}
	return node
}

func logTerms(node *Node) []int {
	node.mu.Lock()
	defer node.mu.Unlock()
	var terms []int
	for _, entry := range node.log[1:] {
		terms = append(terms, entry.Term)
	}
	return terms
}
