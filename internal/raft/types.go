package raft

import (
	"context"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (role Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[role]
}

type LogEntry struct {
	Term    int
	Command []byte
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
	PreVote      bool
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term     int
	Success  bool
	Protocol int
}

type ApplyMsg struct {
	Index   int
	Command []byte

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// ReadIndexArgs asks the leader for an index a linearizable read may be served at.
type ReadIndexArgs struct {
	Term int
}

// ReadIndexReply carries the leader's confirmed commit index; NotReady means it has no entry of its term committed yet.
type ReadIndexReply struct {
	Term     int
	Index    int
	Ok       bool
	NotReady bool
}

type Transport interface {
	RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error)
	ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error)
}

type RPCHandler interface {
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
	HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply
	HandleReadIndex(args ReadIndexArgs) ReadIndexReply
}

type Config struct {
	ID                 int
	Peers              []int
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	// LeaseReads lets the leader serve reads alone while a majority acked its heartbeats less than ElectionTimeoutMin-MaxClockDrift ago.
	LeaseReads bool
	// MaxClockDrift is how much the leader's clock may run faster than a follower's over one ElectionTimeoutMin (process pauses included).
	MaxClockDrift time.Duration
	// Clock replaces time.Now (tests inject a clock that lies).
	Clock func() time.Time

	// UnsafeSkipVotePromise lets a voter grant votes right after hearing from a leader; it breaks leases and exists for negative-control tests.
	UnsafeSkipVotePromise bool
}

func DefaultConfig(id int, peers []int) Config {
	return Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		LeaseReads:         true,
		MaxClockDrift:      50 * time.Millisecond,
	}
}
