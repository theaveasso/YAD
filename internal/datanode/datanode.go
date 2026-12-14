// Package datanode starts one replica of a data group: storage, Raft, the state machine and its HTTP layer.
package datanode

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"time"

	"github.com/theaveasso/YAD/internal/kvhttp"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/lsm"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

// Config is everything a data replica needs to start.
type Config struct {
	ID                int
	Group             int
	RaftAddresses     map[int]string
	HTTPAddresses     map[int]string
	RaftListener      net.Listener
	DataDir           string
	Controller        *shardctrl.Client
	InternalToken     string
	DefaultRead       string
	MinIsolation      kvraft.Isolation
	LeaseReads        bool
	MaxClockDrift     time.Duration
	MaxRaftStateBytes int
	// Prepare runs after the disk is open and before Raft starts, to restore or archive snapshots; nil skips it.
	Prepare func(persister raft.Persister, options *kvraft.ServerOptions) error
}

// Node is a running data replica.
type Node struct {
	raftNode     *raft.Node
	server       *kvraft.Server
	store        *lsm.DB
	raftListener net.Listener
	handler      http.Handler
}

// Start opens the replica's disk, starts Raft and the state machine, and returns once they run.
func Start(config Config) (*Node, error) {
	storeOptions := lsm.DefaultOptions()
	// Every start rebuilds the store from the Raft snapshot and log, so flushing its WAL on each write buys nothing.
	storeOptions.SyncWrites = false
	store, err := lsm.Open(config.DataDir, storeOptions)
	if err != nil {
		return nil, err
	}
	node, err := start(config, store)
	if err != nil {
		store.Close()
		return nil, err
	}
	return node, nil
}

func start(config Config, store *lsm.DB) (*Node, error) {
	persister, err := raft.NewFilePersister(filepath.Join(config.DataDir, "raft"))
	if err != nil {
		return nil, err
	}
	if snapshot, err := persister.ReadSnapshot(); err == nil && len(snapshot) > 0 {
		if err := kvraft.CheckSnapshot(snapshot); err != nil {
			return nil, fmt.Errorf("the Raft snapshot in %s can't be used: %w", config.DataDir, err)
		}
	}
	options, err := serverOptions(config)
	if err != nil {
		return nil, err
	}
	if config.Prepare != nil {
		if err := config.Prepare(persister, &options); err != nil {
			return nil, err
		}
	}
	raftConfig := raft.DefaultConfig(config.ID, peerIDs(config.RaftAddresses))
	raftConfig.LeaseReads, raftConfig.MaxClockDrift = config.LeaseReads, config.MaxClockDrift
	applyCh := make(chan raft.ApplyMsg)
	raftNode, err := raft.NewNode(raftConfig, raft.NewRPCTransport(config.RaftAddresses), persister, applyCh)
	if err != nil {
		return nil, err
	}
	go raft.ServeRPC(config.RaftListener, raftNode)
	server := kvraft.NewServer(raftNode, store, applyCh, persister, options)
	raftNode.Start()
	return &Node{
		raftNode:     raftNode,
		server:       server,
		store:        store,
		raftListener: config.RaftListener,
		handler:      kvhttp.NewHandler(server, config.ID, config.HTTPAddresses),
	}, nil
}

func serverOptions(config Config) (kvraft.ServerOptions, error) {
	options := kvraft.ServerOptions{MaxRaftStateBytes: config.MaxRaftStateBytes, Group: config.Group, DefaultRead: config.DefaultRead, MinIsolation: config.MinIsolation}
	if config.Controller == nil {
		return options, nil
	}
	if config.InternalToken == "" {
		return options, errors.New("a controller is set but the internal token is empty: groups need it to move shards between them")
	}
	options.InternalToken = config.InternalToken
	options.Controller = config.Controller
	options.ShardTransport = kvhttp.NewShardTransport(config.InternalToken)
	for _, peerID := range peerIDs(config.RaftAddresses) {
		options.GroupServers = append(options.GroupServers, config.HTTPAddresses[peerID])
	}
	return options, nil
}

func peerIDs(addresses map[int]string) []int {
	ids := make([]int, 0, len(addresses))
	for id := range addresses {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Handler serves the replica's HTTP API.
func (node *Node) Handler() http.Handler { return node.handler }

// LastApplied is the index of the last log entry this replica has applied.
func (node *Node) LastApplied() int {
	_, lastApplied := node.raftNode.Progress()
	return lastApplied
}

// Close stops Raft and the state machine, and closes the disk.
func (node *Node) Close() error {
	node.raftNode.Stop()
	node.server.Close()
	node.raftListener.Close()
	return node.store.Close()
}
