package raft

import (
	"fmt"
	"testing"
	"time"
)

func nodeWithCommands(applyCh chan ApplyMsg, count int) *Node {
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, NewMemoryPersister(), applyCh))
	for number := 1; number <= count; number++ {
		node.log = append(node.log, LogEntry{Term: 1, Command: []byte(fmt.Sprintf("c%d", number))})
	}
	return node
}

func receiveApplied(t *testing.T, applyCh chan ApplyMsg, wantIndexes ...int) {
	t.Helper()
	for _, wantIndex := range wantIndexes {
		select {
		case message := <-applyCh:
			if message.Index != wantIndex || string(message.Command) != fmt.Sprintf("c%d", wantIndex) {
				t.Fatalf("applied %d %q, want %d %q", message.Index, message.Command, wantIndex, fmt.Sprintf("c%d", wantIndex))
			}
		case <-time.After(time.Second):
			t.Fatalf("index %d was never applied", wantIndex)
		}
	}
}

func TestApplyInOrder(t *testing.T) {
	applyCh := make(chan ApplyMsg, 10)
	node := nodeWithCommands(applyCh, 5)

	node.commitIndex = 3
	node.applyCommitted()
	receiveApplied(t, applyCh, 1, 2, 3)

	node.commitIndex = 5
	node.applyCommitted()
	receiveApplied(t, applyCh, 4, 5)

	node.applyCommitted()
	select {
	case message := <-applyCh:
		t.Fatalf("index %d applied twice", message.Index)
	default:
	}
	if node.lastApplied != 5 {
		t.Fatalf("lastApplied = %d, want 5", node.lastApplied)
	}
}

func TestApplyDoesNotHoldLock(t *testing.T) {
	applyCh := make(chan ApplyMsg)
	node := nodeWithCommands(applyCh, 1)
	node.commitIndex = 1
	go node.applyCommitted()
	time.Sleep(20 * time.Millisecond)

	answered := make(chan struct{})
	go func() {
		node.State()
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("State() blocked while applyCommitted waited on a full applyCh: the lock is held during the send")
	}
	node.Stop()
}
