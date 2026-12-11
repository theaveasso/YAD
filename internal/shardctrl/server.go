package shardctrl

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

var (
	ErrNotLeader = errors.New("shardctrl: not the leader")
	ErrTimeout   = errors.New("shardctrl: timed out waiting for commit")
)

const commitTimeout = 2 * time.Second

const (
	operationJoin  = "join"
	operationLeave = "leave"
	operationMove  = "move"
)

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

// Server is one replica of the shard controller: a Raft node whose state machine is Configs.
type Server struct {
	node *raft.Node

	mu      sync.Mutex
	configs *Configs
	waiters map[int]chan applyResult
}

// NewServer applies committed commands from applyCh to a fresh Configs.
func NewServer(node *raft.Node, applyCh <-chan raft.ApplyMsg) *Server {
	server := &Server{node: node, configs: NewConfigs(), waiters: map[int]chan applyResult{}}
	go func() {
		for message := range applyCh {
			server.apply(message)
		}
	}()
	return server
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

func (server *Server) apply(message raft.ApplyMsg) {
	if message.SnapshotValid {
		return
	}
	var applied command
	if err := gob.NewDecoder(bytes.NewReader(message.Command)).Decode(&applied); err != nil {
		return
	}

	server.mu.Lock()
	defer server.mu.Unlock()
	result := applyResult{requestID: applied.RequestID}
	switch applied.Operation {
	case operationJoin:
		result.err = server.configs.Join(applied.GroupID, applied.Servers)
	case operationLeave:
		result.err = server.configs.Leave(applied.GroupIDs)
	case operationMove:
		result.err = server.configs.Move(applied.Shard, applied.GroupID)
	}
	if waiter, found := server.waiters[message.Index]; found {
		delete(server.waiters, message.Index)
		waiter <- result
	}
}
