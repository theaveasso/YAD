package raft

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestAStoppedNodeNeitherPromisesNorWrites(t *testing.T) {
	persister := NewMemoryPersister()
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	node.Stop()
	before := persister.StateSize()

	if reply := node.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: 1, LastLogIndex: 10, LastLogTerm: 4}); reply.VoteGranted {
		t.Fatal("a stopped node granted a vote it can no longer make durable")
	}
	if reply := node.HandleAppendEntries(AppendEntriesArgs{Term: 5, LeaderID: 1}); reply.Success {
		t.Fatal("a stopped node acknowledged entries it can no longer make durable")
	}
	if _, _, isLeader := node.Propose([]byte("x")); isLeader {
		t.Fatal("a stopped node accepted a proposal")
	}
	if after := persister.StateSize(); after != before {
		t.Fatalf("a stopped node wrote its state (%d bytes, was %d): its owner may be closing the files", after, before)
	}
}

func TestAStoppedNodeAnswersRPCsWithAnError(t *testing.T) {
	node := mustNode(NewNode(DefaultConfig(0, threePeers), nil, NewMemoryPersister(), nil))
	node.Stop()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go ServeRPC(listener, node)

	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := transport.InstallSnapshot(ctx, 1, InstallSnapshotArgs{Term: 5, LeaderID: 2, LastIncludedIndex: 10, LastIncludedTerm: 4}); err == nil {
		t.Fatal("a stopped node answered InstallSnapshot without an error, which the leader reads as installed")
	}
	if _, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 5, LeaderID: 2}); err == nil {
		t.Fatal("a stopped node answered AppendEntries without an error")
	}
}
