package kvraft

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/raft"
)

var (
	ErrNotLeader = errors.New("kvraft: not the leader")
	ErrTimeout   = errors.New("kvraft: timed out waiting for commit")
)

const commitTimeout = 2 * time.Second

type applyResult struct {
	requestID uint64
	value     []byte
	err       error
}

type Server struct {
	node  *raft.Node
	store kv.Store

	mu      sync.Mutex
	waiters map[int]chan applyResult
}

func NewServer(node *raft.Node, store kv.Store, applyCh <-chan raft.ApplyMsg) *Server {
	server := &Server{node: node, store: store, waiters: map[int]chan applyResult{}}
	go func() {
		for message := range applyCh {
			server.applyMessage(message)
		}
	}()
	return server
}

func (server *Server) IsLeader() bool {
	_, isLeader := server.node.State()
	return isLeader
}

func (server *Server) Put(ctx context.Context, key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	_, err := server.submit(ctx, Command{Operation: OperationPut, Key: key, Value: value})
	return err
}

func (server *Server) Delete(ctx context.Context, key []byte) error {
	_, err := server.submit(ctx, Command{Operation: OperationDelete, Key: key})
	return err
}

func (server *Server) Get(ctx context.Context, key []byte) ([]byte, error) {
	return server.submit(ctx, Command{Operation: OperationGet, Key: key})
}

func (server *Server) submit(ctx context.Context, command Command) ([]byte, error) {
	command.RequestID = rand.Uint64()
	encoded, err := encodeCommand(command)
	if err != nil {
		return nil, err
	}

	server.mu.Lock()
	index, _, isLeader := server.node.Propose(encoded)
	if !isLeader {
		server.mu.Unlock()
		return nil, ErrNotLeader
	}
	waiter := make(chan applyResult, 1)
	server.waiters[index] = waiter
	server.mu.Unlock()

	timer := time.NewTimer(commitTimeout)
	defer timer.Stop()
	select {
	case result := <-waiter:
		if result.requestID != command.RequestID {
			return nil, ErrNotLeader
		}
		return result.value, result.err
	case <-timer.C:
		server.forgetWaiter(index, waiter)
		return nil, ErrTimeout
	case <-ctx.Done():
		server.forgetWaiter(index, waiter)
		return nil, ctx.Err()
	}
}

func (server *Server) forgetWaiter(index int, waiter chan applyResult) {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.waiters[index] == waiter {
		delete(server.waiters, index)
	}
}

func (server *Server) wakeWaiter(index int, result applyResult) {
	server.mu.Lock()
	defer server.mu.Unlock()
	waiter, found := server.waiters[index]
	if !found {
		return
	}
	delete(server.waiters, index)
	waiter <- result
}

func (server *Server) applyMessage(message raft.ApplyMsg) {
	command, err := decodeCommand(message.Command)
	if err != nil {
		return
	}

	result := applyResult{requestID: command.RequestID}
	switch command.Operation {
	case OperationGet:
		result.value, result.err = server.store.Get(command.Key)
	case OperationPut:
		result.err = server.store.Put(command.Key, command.Value)
	case OperationDelete:
		result.err = server.store.Delete(command.Key)
	}
	server.wakeWaiter(message.Index, result)
}
