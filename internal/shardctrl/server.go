package shardctrl

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

var (
	ErrNotLeader = errors.New("shardctrl: not the leader")
	ErrTimeout   = errors.New("shardctrl: timed out waiting for commit")
	ErrNotReady  = errors.New("shardctrl: not ready: this replica cannot confirm it has the newest config")
)

const commitTimeout = 2 * time.Second

const (
	operationJoin  = "join"
	operationLeave = "leave"
	operationMove  = "move"
	operationNoop  = "noop"
)

const noopCheckInterval = 10 * time.Millisecond

type command struct {
	Operation string
	GroupID   int
	Servers   []string
	GroupIDs  []int
	Shard     int
	RequestID uint64
}

type applyResult struct {
	requestID uint64
	err       error
}

// ServerOptions are optional hooks of a controller replica.
type ServerOptions struct {
	// OnConfig is called on the apply goroutine with each new config this replica applies; it must not block.
	OnConfig func(Config)
}

// Server is one replica of the shard controller: a Raft node whose state machine is Configs.
type Server struct {
	node    *raft.Node
	options ServerOptions

	mu             sync.Mutex
	configs        *Configs
	waiters        map[int]chan applyResult
	appliedIndex   int
	appliedChanged chan struct{}
}

// NewServer applies committed commands from applyCh to a fresh Configs.
func NewServer(node *raft.Node, applyCh <-chan raft.ApplyMsg) *Server {
	return NewServerWith(node, applyCh, ServerOptions{})
}

// NewServerWith is NewServer with hooks.
func NewServerWith(node *raft.Node, applyCh <-chan raft.ApplyMsg, options ServerOptions) *Server {
	server := &Server{node: node, options: options, configs: NewConfigs(), waiters: map[int]chan applyResult{}, appliedChanged: make(chan struct{})}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for message := range applyCh {
			server.apply(message)
		}
	}()
	go server.commitANoopInEachTerm(stopped)
	return server
}

func (server *Server) commitANoopInEachTerm(stopped <-chan struct{}) {
	ticker := time.NewTicker(noopCheckInterval)
	defer ticker.Stop()
	proposedIn := -1
	for {
		select {
		case <-stopped:
			return
		case <-ticker.C:
		}
		term, isLeader := server.node.State()
		if !isLeader || term == proposedIn {
			continue
		}
		var buffer bytes.Buffer
		if gob.NewEncoder(&buffer).Encode(command{Operation: operationNoop}) != nil {
			continue
		}
		if _, proposedTerm, stillLeader := server.node.Propose(buffer.Bytes()); stillLeader {
			proposedIn = proposedTerm
		}
	}
}

// ReadQuery answers config num only once this replica has applied everything committed when the query arrived (ReadIndex); a config it already has is answered at once, since configs never change.
func (server *Server) ReadQuery(ctx context.Context, num int) (Config, bool, error) {
	if num >= 0 {
		if config, found := server.Query(num); found {
			return config, true, nil
		}
	}
	index, err := server.node.ReadIndex(ctx)
	if err != nil {
		return Config{}, false, fmt.Errorf("%w: %v", ErrNotReady, err)
	}
	for {
		server.mu.Lock()
		if server.appliedIndex >= index {
			config, found := server.configs.Query(num)
			server.mu.Unlock()
			return config, found, nil
		}
		changed := server.appliedChanged
		server.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return Config{}, false, fmt.Errorf("%w: %v", ErrNotReady, ctx.Err())
		}
	}
}

func (server *Server) Join(ctx context.Context, gid int, servers []string) error {
	return server.submit(ctx, command{Operation: operationJoin, GroupID: gid, Servers: servers})
}

func (server *Server) Leave(ctx context.Context, gids []int) error {
	return server.submit(ctx, command{Operation: operationLeave, GroupIDs: gids})
}

func (server *Server) Move(ctx context.Context, shard, gid int) error {
	return server.submit(ctx, command{Operation: operationMove, Shard: shard, GroupID: gid})
}

// Query answers from this replica's applied configs; a negative num means the newest it has.
func (server *Server) Query(num int) (Config, bool) {
	server.mu.Lock()
	defer server.mu.Unlock()
	return server.configs.Query(num)
}

func (server *Server) submit(ctx context.Context, submitted command) error {
	submitted.RequestID = rand.Uint64()
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(submitted); err != nil {
		return err
	}

	server.mu.Lock()
	index, _, isLeader := server.node.Propose(buffer.Bytes())
	if !isLeader {
		server.mu.Unlock()
		return ErrNotLeader
	}
	waiter := make(chan applyResult, 1)
	server.waiters[index] = waiter
	server.mu.Unlock()

	timer := time.NewTimer(commitTimeout)
	defer timer.Stop()
	select {
	case result := <-waiter:
		if result.requestID != submitted.RequestID {
			return ErrNotLeader
		}
		return result.err
	case <-timer.C:
		server.forgetWaiter(index, waiter)
		return ErrTimeout
	case <-ctx.Done():
		server.forgetWaiter(index, waiter)
		return ctx.Err()
	}
}

func (server *Server) forgetWaiter(index int, waiter chan applyResult) {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.waiters[index] == waiter {
		delete(server.waiters, index)
	}
}

func (server *Server) installHistory(message raft.ApplyMsg) {
	history, err := DecodeHistory(message.Snapshot)
	if err != nil {
		panic(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	server.configs = &Configs{history: history}
	server.markApplied(message.SnapshotIndex)
}

func (server *Server) markApplied(index int) {
	server.appliedIndex = index
	close(server.appliedChanged)
	server.appliedChanged = make(chan struct{})
}

func (server *Server) apply(message raft.ApplyMsg) {
	if message.SnapshotValid {
		server.installHistory(message)
		return
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	server.markApplied(message.Index)
	newestBefore := len(server.configs.history)

	var applied command
	if err := gob.NewDecoder(bytes.NewReader(message.Command)).Decode(&applied); err != nil {
		return
	}
	result := applyResult{requestID: applied.RequestID}
	switch applied.Operation {
	case operationJoin:
		result.err = server.configs.Join(applied.GroupID, applied.Servers)
	case operationLeave:
		result.err = server.configs.Leave(applied.GroupIDs)
	case operationMove:
		result.err = server.configs.Move(applied.Shard, applied.GroupID)
	}
	if server.options.OnConfig != nil && len(server.configs.history) > newestBefore {
		server.options.OnConfig(server.configs.Latest())
	}
	if waiter, found := server.waiters[message.Index]; found {
		delete(server.waiters, message.Index)
		waiter <- result
	}
}
