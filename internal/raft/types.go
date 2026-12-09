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
	Term    int
	Success bool
}

type ApplyMsg struct {
	Index   int
	Command []byte
}

type Transport interface {
	RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error)
}

type RPCHandler interface {
	HandleRequestVote(args RequestVoteArgs) RequestVoteReply
	HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply
}

type Config struct {
	ID                 int
	Peers              []int
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
}

func DefaultConfig(id int, peers []int) Config {
	return Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
	}
}
