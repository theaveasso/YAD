package kvraft

import (
	"context"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/raft"
)

var (
	ErrNotLeader = wire.ErrNotLeader
	ErrTimeout   = wire.ErrTimeout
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
	ExtraMetrics func(io.Writer)
	// Group is this replica group's ID; with no Controller the server owns every shard.
	Group      int
	Controller ConfigSource
	// GroupServers are the client-facing HTTP addresses of this group's servers, sent with Join.
	GroupServers []string
	// ShardTransport fetches and deletes shards on other groups; required with a Controller.
	ShardTransport ShardTransport
	// InternalToken must accompany shard transfers between groups; empty refuses them all.
	InternalToken string
	// VersionRetention is how long a snapshot stays readable before its old versions may be vacuumed (default 30 s).
	VersionRetention time.Duration
	// VacuumEvery is how often the leader proposes a new watermark (default 5 s).
	VacuumEvery time.Duration
	// ChangeRetention is how long the change feed keeps an event, at least (default 2 min); it never trims past the version watermark.
	ChangeRetention time.Duration
	// DefaultRead is the read path of a GET that names none: log, readindex (default), lease or follower.
	DefaultRead string
	// Incarnation names the restore this server's disk belongs to (empty: the original cluster); shown in /status.
	Incarnation string
	// MinIsolation serializable refuses snapshot-isolation commits, so every committed history is serializable; empty or snapshot allows both.
	MinIsolation Isolation

	unsafeLocalReads       bool
	dropMovedDuplicates    bool
	dropMovedTxnState      bool
	skipWriteConflictCheck bool
	skipRangeValidation    bool
	maxScanPage            int
	holdProtocol           bool
	dropMovedFeed          bool

	followerReadsSkipReadIndex bool
}

type Server struct {
	node      *raft.Node
	store     kv.Store
	persister raft.Persister
	options   ServerOptions

	sizeAfterSnapshot int

	stateMu         sync.RWMutex
	state           groupState
	shardsInstalled atomic.Int64

	versionsVacuumed   atomic.Int64
	rangeChecks        atomic.Int64
	rangeEventsScanned atomic.Int64
	eventsSent         atomic.Int64
	feedTrimmedAnswers atomic.Int64
	consumers          consumerLags

	feedMu      sync.Mutex
	feedChanged chan struct{}

	appliedIndex   int
	appliedMu      sync.Mutex
	appliedChanged chan struct{}
	reads          *readStats

	mu      sync.Mutex
	waiters map[int]chan applyResult

	stopMigration chan struct{}
	stopLoops     chan struct{}
	loops         sync.WaitGroup
	closeOnce     sync.Once
}

func NewServer(node *raft.Node, store kv.Store, applyCh <-chan raft.ApplyMsg, persister raft.Persister, options ServerOptions) *Server {
	server := &Server{
		node:      node,
		store:     store,
		persister: persister,
		options:   options,
		state:     newStandaloneState(),
		waiters:   map[int]chan applyResult{},
		reads:     newReadStats(),
	}
	if server.options.Group == 0 {
		server.options.Group = 1
	}
	if server.options.VersionRetention <= 0 {
		server.options.VersionRetention = defaultVersionRetention
	}
	if server.options.VacuumEvery <= 0 {
		server.options.VacuumEvery = defaultVacuumEvery
	}
	if server.options.DefaultRead == "" {
		server.options.DefaultRead = ReadIndexed
	}
	if server.options.ChangeRetention <= 0 {
		server.options.ChangeRetention = defaultChangeRetention
	}
	if snapshot, err := persister.ReadSnapshot(); err == nil && len(snapshot) == 0 {
		if err := wipeStore(store); err != nil {
			panic(err)
		}
	}
	if options.Controller != nil {
		server.state = newGroupState()
		if server.options.ShardTransport == nil {
			panic("kvraft: a server with a Controller needs a ShardTransport to move shards")
		}
	}
	server.stopLoops = make(chan struct{})
	server.loops.Go(func() { server.runVersionGC(server.stopLoops) })
	server.loops.Go(func() { server.runFeedTrim(server.stopLoops) })
	server.loops.Go(func() { server.runProtocolGate(server.stopLoops) })
	server.loops.Go(func() { server.runFreezeExpiry(server.stopLoops) })
	if options.Controller != nil {
		server.stopMigration = make(chan struct{})
		server.loops.Go(func() { server.runMigration(server.stopMigration) })
	}
	server.loops.Go(func() {
		for {
			select {
			case <-server.stopLoops:
				return
			case message := <-applyCh:
				server.applyMessage(message)
			}
		}
	})
	return server
}

// Close stops applying the Raft log and every background loop, and returns once none of them can touch the
// store, so the owner may close it next; the Raft node is stopped by its owner.
func (server *Server) Close() {
	server.closeOnce.Do(func() {
		close(server.stopLoops)
		if server.stopMigration != nil {
			close(server.stopMigration)
		}
	})
	server.loops.Wait()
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
	if command.Operation == OperationCommit {
		if err := checkSingleShard(command); err != nil {
			return nil, err
		}
		if server.options.MinIsolation == IsolationSerializable && command.Isolation != IsolationSerializable {
			return nil, ErrIsolationTooWeak
		}
		if len(command.ReadRanges) > 0 && server.currentProtocol() < protocolRanges {
			return nil, ErrRangesNotEnabled
		}
	}
	if !ValidReadMode(command.Read) {
		return nil, errBadReadMode
	}
	if command.Operation == OperationChanges || command.Operation == OperationChangesSnapshot {
		return server.unloggedRead(ctx, command, func() ([]byte, error) { return server.readFeed(ctx, command) })
	}
	if command.Operation == OperationHoldSnapshot {
		command.ProposedAt = time.Now().UnixNano()
	}
	shard := CommandShard(command)
	if command.Operation == OperationTxnScan {
		return server.unloggedRead(ctx, command, func() ([]byte, error) { return server.readScan(command) })
	}
	if command.Operation == OperationSnapshotGet {
		return server.unloggedRead(ctx, command, func() ([]byte, error) { return server.snapshotGet(command) })
	}
	if server.options.unsafeLocalReads && command.Operation == OperationGet {
		server.stateMu.RLock()
		defer server.stateMu.RUnlock()
		return server.newestValue(shard, command.Key)
	}
	if server.IsLeader() && !server.serves(shard) {
		return nil, ErrWrongGroup
	}
	if command.Operation == OperationGet {
		return server.linearizableGet(ctx, command)
	}
	return server.Submit(ctx, command)
}

func (server *Server) serves(shard int) bool {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.serves(shard)
}

// Submit proposes command through Raft and waits until it is applied, skipping the leader and shard checks Execute makes.
func (server *Server) Submit(ctx context.Context, command Command) ([]byte, error) {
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

func (server *Server) installSnapshot(message raft.ApplyMsg) {
	server.stateMu.Lock()
	defer server.stateMu.Unlock()
	state, err := restoreSnapshot(server.store, message.Snapshot)
	if err != nil {
		panic(err)
	}
	server.state = state
	server.appliedIndex = message.SnapshotIndex
	server.sizeAfterSnapshot = server.persister.StateSize()
	server.signalFeed()
	server.signalApplied()
}

func snapshotDue(stateSize, sizeAfterSnapshot, limit int) bool {
	return limit > 0 && stateSize >= limit && stateSize-sizeAfterSnapshot >= limit/2
}

func (server *Server) snapshotIfNeeded(index int) {
	if !snapshotDue(server.persister.StateSize(), server.sizeAfterSnapshot, server.options.MaxRaftStateBytes) {
		return
	}
	data, err := encodeSnapshot(server.store, server.state)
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
	server.stateMu.Lock()
	result := applyResult{}
	if err == nil {
		result = server.applyCommand(command)
	}
	server.appliedIndex = message.Index
	server.stateMu.Unlock()
	server.signalApplied()
	if err != nil {
		return
	}
	server.wakeWaiter(message.Index, result)
	server.snapshotIfNeeded(message.Index)
}

// CommandShard is the shard a command acts on: the one it names, or the one its key hashes to.
func CommandShard(command Command) int {
	switch command.Operation {
	case OperationChanges, OperationChangesSnapshot, OperationHoldSnapshot, OperationTxnScan:
		return command.Shard
	}
	return shardctrl.ShardOf(command.Key)
}
