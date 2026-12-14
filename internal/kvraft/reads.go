package kvraft

import (
	"context"
	"errors"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/metrics"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	ReadLog      = "log"
	ReadIndexed  = "readindex"
	ReadLease    = "lease"
	ReadFollower = "follower"

	pathLog       = "log"
	pathReadIndex = "readindex"
	pathLease     = "lease"
	pathFollower  = "follower"
	pathLeader    = "leader"

	readIndexTimeout  = time.Second
	followerClockWait = time.Second
)

// LatencyBoundsSeconds are the histogram buckets of request latency.
var LatencyBoundsSeconds = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}

var errBadReadMode = wire.ErrBadReadMode

// ValidReadMode reports whether mode is empty or one of log, readindex, lease and follower.
func ValidReadMode(mode string) bool {
	return mode == "" || slices.Contains([]string{ReadLog, ReadIndexed, ReadLease, ReadFollower}, mode)
}

func readIndexPath(mode string, onLeader bool) string {
	if mode == ReadFollower && !onLeader {
		return pathFollower
	}
	return pathReadIndex
}

type readStats struct {
	mu        sync.Mutex
	counts    map[[2]string]int64
	latencies map[string]*metrics.LatencyHistogram
}

func newReadStats() *readStats {
	stats := &readStats{counts: map[[2]string]int64{}, latencies: map[string]*metrics.LatencyHistogram{}}
	for _, path := range []string{pathLog, pathReadIndex, pathLease, pathFollower} {
		stats.latencies[path] = metrics.NewLatencyHistogram(LatencyBoundsSeconds...)
	}
	return stats
}

func (stats *readStats) record(operation, path string, took time.Duration) {
	stats.mu.Lock()
	stats.counts[[2]string{operation, path}]++
	stats.mu.Unlock()
	if histogram, timed := stats.latencies[path]; timed && operation == OperationGet {
		histogram.Observe(took)
	}
}

func (stats *readStats) count(operation, path string) int64 {
	stats.mu.Lock()
	defer stats.mu.Unlock()
	return stats.counts[[2]string{operation, path}]
}

func (stats *readStats) writePrometheus(writer io.Writer, groupLabel string) {
	stats.mu.Lock()
	keys := make([][2]string, 0, len(stats.counts))
	for key := range stats.counts {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(first, second [2]string) int {
		return strings.Compare(first[0]+"/"+first[1], second[0]+"/"+second[1])
	})
	metrics.WriteCounterHeader(writer, "yad_reads_total", "Reads served by this node, by operation and path (log, readindex, lease, follower; leader or follower for snapshot and feed reads).")
	for _, key := range keys {
		metrics.WriteSample(writer, "yad_reads_total", groupLabel+`,operation="`+key[0]+`",path="`+key[1]+`"`, float64(stats.counts[key]))
	}
	stats.mu.Unlock()
	metrics.WriteHistogramHeader(writer, "yad_read_duration_seconds", "Time this node took to serve a plain get, by path (routing not included).")
	for _, path := range []string{pathLog, pathReadIndex, pathLease, pathFollower} {
		stats.latencies[path].WritePrometheus(writer, "yad_read_duration_seconds", groupLabel+`,path="`+path+`"`)
	}
}

func (server *Server) appliedSignal() <-chan struct{} {
	server.appliedMu.Lock()
	defer server.appliedMu.Unlock()
	if server.appliedChanged == nil {
		server.appliedChanged = make(chan struct{})
	}
	return server.appliedChanged
}

func (server *Server) signalApplied() {
	server.appliedMu.Lock()
	defer server.appliedMu.Unlock()
	if server.appliedChanged != nil {
		close(server.appliedChanged)
		server.appliedChanged = nil
	}
}

func (server *Server) untilApplied(ctx context.Context, limit time.Duration, ready func() bool) bool {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	for {
		changed := server.appliedSignal()
		server.stateMu.RLock()
		done := ready()
		server.stateMu.RUnlock()
		if done {
			return true
		}
		select {
		case <-changed:
		case <-deadline.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (server *Server) readAt(ctx context.Context, index int, command Command) ([]byte, error) {
	if !server.untilApplied(ctx, commitTimeout, func() bool { return server.appliedIndex >= index }) {
		return nil, ErrTimeout
	}
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	shard := shardctrl.ShardOf(command.Key)
	if !server.state.serves(shard) {
		return nil, ErrWrongGroup
	}
	return server.newestValue(shard, command.Key)
}

func readIndexError(err error) error {
	if errors.Is(err, raft.ErrLeaderNotReady) {
		return err
	}
	return ErrNotLeader
}

func (server *Server) readIndex(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, readIndexTimeout)
	defer cancel()
	index, err := server.node.ReadIndex(ctx)
	if err != nil {
		return 0, readIndexError(err)
	}
	return index, nil
}

func (server *Server) linearizableGet(ctx context.Context, command Command) ([]byte, error) {
	started := time.Now()
	value, path, err := server.getByMode(ctx, command)
	if err == nil || errors.Is(err, kv.ErrNotFound) {
		server.reads.record(OperationGet, path, time.Since(started))
	}
	return value, err
}

func (server *Server) getByMode(ctx context.Context, command Command) ([]byte, string, error) {
	mode := command.Read
	if mode == "" {
		mode = server.options.DefaultRead
	}
	onLeader := server.IsLeader()
	switch {
	case mode == ReadLog:
		value, err := server.Submit(ctx, command)
		return value, pathLog, err
	case mode != ReadFollower && !onLeader:
		return nil, "", ErrNotLeader
	case mode == ReadFollower && !onLeader && server.options.followerReadsSkipReadIndex:
		server.stateMu.RLock()
		index := server.appliedIndex
		server.stateMu.RUnlock()
		value, err := server.readAt(ctx, index, command)
		return value, pathFollower, err
	case mode == ReadLease:
		if index, term, held := server.node.LeaseRead(); held {
			value, err := server.readAt(ctx, index, command)
			if server.node.LeaseHeld(term) {
				return value, pathLease, err
			}
		}
	}
	index, err := server.readIndex(ctx)
	switch {
	case errors.Is(err, raft.ErrLeaderNotReady) && onLeader:
		value, err := server.Submit(ctx, command)
		return value, pathLog, err
	case err != nil:
		return nil, "", ErrNotLeader
	}
	value, err := server.readAt(ctx, index, command)
	return value, readIndexPath(mode, onLeader), err
}

func (server *Server) unloggedRead(ctx context.Context, command Command, read func() ([]byte, error)) ([]byte, error) {
	onLeader := server.IsLeader()
	if !onLeader && command.Read != ReadFollower {
		return nil, ErrNotLeader
	}
	value, err := read()
	if errors.Is(err, ErrSnapshotAhead) {
		server.untilApplied(ctx, followerClockWait, func() bool { return server.clockReaches(command) })
		value, err = read()
	}
	if err == nil {
		path := pathFollower
		if onLeader {
			path = pathLeader
		}
		server.reads.record(command.Operation, path, 0)
	}
	return value, err
}

func (server *Server) clockReaches(command Command) bool {
	shard := command.Shard
	if command.Operation == OperationSnapshotGet {
		shard = shardctrl.ShardOf(command.Key)
	}
	if shard < 0 || shard >= shardctrl.NumShards {
		return true
	}
	return server.state.Txn[shard].Clock >= command.Snapshot
}

func (server *Server) writeReadMetrics(writer io.Writer, groupLabel string) {
	server.reads.writePrometheus(writer, groupLabel)
	held := 0.0
	if server.node.HoldsLease() {
		held = 1
	}
	metrics.WriteLabelledGauge(writer, "yad_raft_lease_held", "1 if this node is a leader holding a read lease.", groupLabel, held)
}
