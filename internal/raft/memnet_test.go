package raft

import (
	"context"
	"errors"
	"testing"
)

func TestNetworkPartition(t *testing.T) {
	network := NewNetwork()
	peers := []int{0, 1, 2}
	for _, id := range peers {
		network.Register(id, mustNode(NewNode(DefaultConfig(id, peers), network.TransportFor(id), NewMemoryPersister(), nil)))
	}
	reachable := func(fromID, toID int) bool {
		_, err := network.TransportFor(fromID).RequestVote(context.Background(), toID, RequestVoteArgs{})
		if err != nil && !errors.Is(err, errUnreachable) {
			t.Fatalf("unexpected error: %v", err)
		}
		return err == nil
	}

	if !reachable(0, 1) {
		t.Fatal("0→1 unreachable before any partition")
	}
	network.Partition([]int{0}, []int{1, 2})
	if reachable(0, 1) {
		t.Fatal("0→1 reachable across a partition")
	}
	if !reachable(1, 2) {
		t.Fatal("1→2 unreachable inside the same group")
	}
	network.Heal()
	if !reachable(0, 1) {
		t.Fatal("0→1 unreachable after Heal")
	}
	network.Disconnect(2)
	if reachable(1, 2) || reachable(2, 0) {
		t.Fatal("disconnected node still reachable")
	}
	network.Connect(2)
	if !reachable(1, 2) {
		t.Fatal("reconnected node unreachable")
	}
}
