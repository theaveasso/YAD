package kvraft

import (
	"context"
	"errors"
	"io"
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

type ServerOptions struct {
	MaxRaftStateBytes int
	// OnSnapshot is called on the apply goroutine after each local snapshot; it must not block.
	OnSnapshot func(index, term int, data []byte)
	// ExtraMetrics writes more Prometheus lines at the end of /metrics.
	ExtraMetrics     func(io.Writer)
	unsafeLocalReads bool
}

type Server struct {
	node      *raft.Node
	store     kv.Store
	persister raft.Persister
	options   ServerOptions

	lastSequence      map[uint64]uint64
	sizeAfterSnapshot int

	mu      sync.Mutex
	waiters map[int]chan applyResult
}

func NewServer(node *raft.Node, store kv.Store, applyCh <-chan raft.ApplyMsg, persister raft.Persister, options ServerOptions) *Server {
	server := &Server{
		node:         node,
		store:        store,
		persister:    persister,
		options:      options,
		lastSequence: map[uint64]uint64{},
		waiters:      map[int]chan applyResult{},
	}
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
	_, err := server.Execute(ctx, Command{Operation: OperationPut, Key: key, Value: value})
	return err
}

func (server *Server) Delete(ctx context.Context, key []byte) error {
	_, err := server.Execute(ctx, Command{Operation: OperationDelete, Key: key})
	return err
}

func (server *Server) Get(ctx context.Context, key []byte) ([]byte, error) {
	return server.Execute(ctx, Command{Operation: OperationGet, Key: key})
}

func (server *Server) Execute(ctx context.Context, command Command) ([]byte, error) {
	if command.Operation == OperationPut && len(command.Key) == 0 {
		return nil, kv.ErrEmptyKey
	}
	if server.options.unsafeLocalReads && command.Operation == OperationGet {
		return server.store.Get(command.Key)
	}
	return server.submit(ctx, command)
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

func (server *Server) isDuplicate(command Command) bool {
	return command.ClientID != 0 && command.Operation != OperationGet && command.Sequence <= server.lastSequence[command.ClientID]
}

func (server *Server) installSnapshot(message raft.ApplyMsg) {
	lastSequence, err := restoreSnapshot(server.store, message.Snapshot)
	if err != nil {
		panic(err)
	}
	server.lastSequence = lastSequence
	server.sizeAfterSnapshot = server.persister.StateSize()
}

func snapshotDue(stateSize, sizeAfterSnapshot, limit int) bool {
	return limit > 0 && stateSize >= limit && stateSize-sizeAfterSnapshot >= limit/2
}

func (server *Server) snapshotIfNeeded(index int) {
	if !snapshotDue(server.persister.StateSize(), server.sizeAfterSnapshot, server.options.MaxRaftStateBytes) {
		return
	}
	data, err := encodeSnapshot(server.store, server.lastSequence)
	if err != nil {
		panic(err)
	}
	term, taken := server.node.Snapshot(index, data)
	if taken {
		server.sizeAfterSnapshot = server.persister.StateSize()
	}
	if taken && server.options.OnSnapshot != nil {
		server.options.OnSnapshot(index, term, data)
	}
}

func (server *Server) applyMessage(message raft.ApplyMsg) {
	if message.SnapshotValid {
		server.installSnapshot(message)
		return
	}
	command, err := decodeCommand(message.Command)
	if err != nil {
		return
	}

	result := applyResult{requestID: command.RequestID}
	duplicate := server.isDuplicate(command)
	if !duplicate && command.ClientID != 0 && command.Operation != OperationGet {
		server.lastSequence[command.ClientID] = command.Sequence
	}

	switch command.Operation {
	case OperationGet:
		result.value, result.err = server.store.Get(command.Key)
	case OperationPut:
		if !duplicate {
			result.err = server.store.Put(command.Key, command.Value)
		}
	case OperationDelete:
		if !duplicate {
			result.err = server.store.Delete(command.Key)
		}
	}
	server.wakeWaiter(message.Index, result)
	server.snapshotIfNeeded(message.Index)
}
