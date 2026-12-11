package raft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"testing"
	"time"
)

type testCluster struct {
	t          *testing.T
	network    *Network
	peers      []int
	nodes      []*Node
	persisters []*MemoryPersister
	transports []*FaultyTransport
	crashed    map[int]bool
	configure  func(config *Config)
	nodesMu    sync.Mutex

	mu          sync.Mutex
	applied     [][]ApplyMsg
	generations []int
}

func mustNode(node *Node, err error) *Node {
	if err != nil {
		panic(err)
	}
	return node
}

func newTestCluster(t *testing.T, size int) *testCluster {
	return newConfiguredTestCluster(t, size, nil)
}

func newConfiguredTestCluster(t *testing.T, size int, configure func(config *Config)) *testCluster {
	t.Helper()
	cluster := &testCluster{
		configure:   configure,
		t:           t,
		network:     NewNetwork(),
		nodes:       make([]*Node, size),
		persisters:  make([]*MemoryPersister, size),
		transports:  make([]*FaultyTransport, size),
		crashed:     map[int]bool{},
		applied:     make([][]ApplyMsg, size),
		generations: make([]int, size),
	}
	for id := range size {
		cluster.peers = append(cluster.peers, id)
	}
	for _, id := range cluster.peers {
		cluster.persisters[id] = NewMemoryPersister()
		cluster.transports[id] = NewFaultyTransport(cluster.network.TransportFor(id), Faults{}, uint64(time.Now().UnixNano())+uint64(id))
		cluster.startNode(id)
	}
	t.Cleanup(func() {
		cluster.nodesMu.Lock()
		defer cluster.nodesMu.Unlock()
		for _, node := range cluster.nodes {
			node.Stop()
		}
	})
	return cluster
}

func (cluster *testCluster) node(id int) *Node {
	cluster.nodesMu.Lock()
	defer cluster.nodesMu.Unlock()
	return cluster.nodes[id]
}

func (cluster *testCluster) setUnreliable(unreliable bool) {
	faults := Faults{}
	if unreliable {
		faults = Unreliable
	}
	for _, transport := range cluster.transports {
		transport.SetFaults(faults)
	}
}

func (cluster *testCluster) startNode(id int) {
	cluster.mu.Lock()
	cluster.generations[id]++
	generation := cluster.generations[id]
	cluster.applied[id] = nil
	cluster.mu.Unlock()

	applyCh := make(chan ApplyMsg)
	config := DefaultConfig(id, cluster.peers)
	if cluster.configure != nil {
		cluster.configure(&config)
	}
	node, err := NewNode(config, cluster.transports[id], cluster.persisters[id], applyCh)
	if err != nil {
		cluster.t.Fatalf("node %d: NewNode: %v", id, err)
	}
	cluster.nodesMu.Lock()
	cluster.nodes[id] = node
	cluster.nodesMu.Unlock()
	cluster.network.Register(id, node)
	go cluster.collect(id, generation, node, applyCh)
	node.Start()
}

func (cluster *testCluster) crash(id int) {
	cluster.network.Disconnect(id)
	cluster.node(id).Stop()
	cluster.persisters[id] = cluster.persisters[id].Copy()
	cluster.crashed[id] = true
}

func (cluster *testCluster) restart(id int) {
	if !cluster.crashed[id] {
		cluster.crash(id)
	}
	cluster.startNode(id)
	delete(cluster.crashed, id)
	cluster.network.Connect(id)
}

const snapshotEvery = 10

func encodeAppliedCommands(messages []ApplyMsg) []byte {
	var commands [][]byte
	for _, message := range messages {
		commands = append(commands, message.Command)
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(commands); err != nil {
		panic(err)
	}
	return buffer.Bytes()
}

func decodeAppliedCommands(data []byte) []ApplyMsg {
	var commands [][]byte
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&commands); err != nil {
		panic(err)
	}
	var messages []ApplyMsg
	for position, command := range commands {
		messages = append(messages, ApplyMsg{Index: position + 1, Command: command})
	}
	return messages
}

func (cluster *testCluster) collect(id, generation int, node *Node, applyCh <-chan ApplyMsg) {
	for {
		select {
		case <-node.stopCh:
			return
		case message := <-applyCh:
			cluster.mu.Lock()
			if cluster.generations[id] != generation {
				cluster.mu.Unlock()
				return
			}
			if message.SnapshotValid {
				restored := decodeAppliedCommands(message.Snapshot)
				if len(restored) != message.SnapshotIndex {
					cluster.t.Errorf("node %d: snapshot at index %d holds %d commands", id, message.SnapshotIndex, len(restored))
				}
				cluster.applied[id] = restored
				cluster.mu.Unlock()
				continue
			}
			previous := len(cluster.applied[id])
			if message.Index != previous+1 {
				cluster.t.Errorf("node %d applied index %d after %d entries: out of order", id, message.Index, previous)
			}
			cluster.applied[id] = append(cluster.applied[id], message)
			var snapshot []byte
			if message.Index%snapshotEvery == 0 {
				snapshot = encodeAppliedCommands(cluster.applied[id])
			}
			cluster.mu.Unlock()
			if snapshot != nil {
				node.Snapshot(message.Index, snapshot)
			}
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
			if term, isLeader := cluster.node(id).State(); isLeader {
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
		if _, isLeader := cluster.node(id).State(); isLeader {
			cluster.t.Fatalf("node %d is leader, expected no leader among %v", id, among)
		}
	}
}

func (cluster *testCluster) checkTermsAgree() int {
	cluster.t.Helper()
	agreedTerm := -1
	for _, id := range cluster.connectedNodes() {
		term, _ := cluster.node(id).State()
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
	return cluster.oneWithin(command, expectedNodes, 5*time.Second)
}

func (cluster *testCluster) oneWithin(command string, expectedNodes int, limit time.Duration) int {
	cluster.t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		for _, id := range cluster.connectedNodes() {
			index, _, isLeader := cluster.node(id).Propose([]byte(command))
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
	cluster.t.Fatalf("command %q was not committed on %d nodes within %v", command, expectedNodes, limit)
	return -1
}

func newUnstartedNode(id int, peers []int, logTerms ...int) *Node {
	node := mustNode(NewNode(DefaultConfig(id, peers), nil, NewMemoryPersister(), nil))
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
