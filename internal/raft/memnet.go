package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

var errUnreachable = errors.New("raft: peer unreachable")

type Network struct {
	mu           sync.Mutex
	handlers     map[int]RPCHandler
	disconnected map[int]bool
	groupOf      map[int]int
}

func NewNetwork() *Network {
	return &Network{handlers: map[int]RPCHandler{}, disconnected: map[int]bool{}}
}

func (network *Network) Register(id int, handler RPCHandler) {
	network.mu.Lock()
	defer network.mu.Unlock()
	network.handlers[id] = handler
}

func (network *Network) Disconnect(id int) {
	network.mu.Lock()
	defer network.mu.Unlock()
	network.disconnected[id] = true
}

func (network *Network) Connect(id int) {
	network.mu.Lock()
	defer network.mu.Unlock()
	delete(network.disconnected, id)
}

func (network *Network) IsConnected(id int) bool {
	network.mu.Lock()
	defer network.mu.Unlock()
	return !network.disconnected[id]
}

func (network *Network) Partition(groups ...[]int) {
	network.mu.Lock()
	defer network.mu.Unlock()
	network.groupOf = map[int]int{}
	for groupNumber, members := range groups {
		for _, id := range members {
			network.groupOf[id] = groupNumber
		}
	}
}

func (network *Network) Heal() {
	network.mu.Lock()
	defer network.mu.Unlock()
	network.groupOf = nil
	network.disconnected = map[int]bool{}
}

func (network *Network) canTalk(fromID, toID int) bool {
	network.mu.Lock()
	defer network.mu.Unlock()
	if network.disconnected[fromID] || network.disconnected[toID] {
		return false
	}
	if network.groupOf != nil && network.groupOf[fromID] != network.groupOf[toID] {
		return false
	}
	return network.handlers[toID] != nil
}

func (network *Network) handler(id int) RPCHandler {
	network.mu.Lock()
	defer network.mu.Unlock()
	return network.handlers[id]
}

func (network *Network) TransportFor(fromID int) Transport {
	return &memTransport{network: network, fromID: fromID}
}

type memTransport struct {
	network *Network
	fromID  int
}

func smallDelay() {
	time.Sleep(time.Duration(rand.IntN(5)) * time.Millisecond)
}

func call[Reply any](ctx context.Context, transport *memTransport, peerID int, invoke func(RPCHandler) Reply) (Reply, error) {
	var zero Reply
	if !transport.network.canTalk(transport.fromID, peerID) {
		smallDelay()
		return zero, errUnreachable
	}
	handler := transport.network.handler(peerID)
	replies := make(chan Reply, 1)
	go func() { replies <- invoke(handler) }()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case reply := <-replies:
		if !transport.network.canTalk(peerID, transport.fromID) {
			return zero, errUnreachable
		}
		return reply, nil
	}
}

func (transport *memTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	return call(ctx, transport, peerID, func(handler RPCHandler) RequestVoteReply {
		return handler.HandleRequestVote(args)
	})
}

func (transport *memTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return call(ctx, transport, peerID, func(handler RPCHandler) AppendEntriesReply {
		return handler.HandleAppendEntries(args)
	})
}

func (transport *memTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return call(ctx, transport, peerID, func(handler RPCHandler) InstallSnapshotReply {
		return handler.HandleInstallSnapshot(args)
	})
}

func (transport *memTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	return call(ctx, transport, peerID, func(handler RPCHandler) ReadIndexReply {
		return handler.HandleReadIndex(args)
	})
}
