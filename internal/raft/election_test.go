package raft

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.checkOneLeader()
	termBefore := cluster.checkTermsAgree()
	time.Sleep(time.Second)
	if termAfter := cluster.checkTermsAgree(); termAfter != termBefore {
		t.Fatalf("term changed from %d to %d with no failures: heartbeats are not suppressing elections", termBefore, termAfter)
	}
	cluster.checkOneLeader()
}

func TestReElection(t *testing.T) {
	cluster := newTestCluster(t, 3)
	firstLeader := cluster.checkOneLeader()

	cluster.network.Disconnect(firstLeader)
	secondLeader := cluster.checkOneLeader()
	if secondLeader == firstLeader {
		t.Fatal("the disconnected leader is still the leader")
	}

	cluster.network.Connect(firstLeader)
	thirdLeader := cluster.checkOneLeader()

	survivor := (thirdLeader + 1) % 3
	cluster.network.Disconnect(thirdLeader)
	cluster.network.Disconnect((thirdLeader + 2) % 3)
	time.Sleep(time.Second)
	cluster.checkNoLeader([]int{survivor})

	cluster.network.Connect(thirdLeader)
	cluster.checkOneLeader()
}

func TestManyElections(t *testing.T) {
	cluster := newTestCluster(t, 7)
	cluster.checkOneLeader()
	for range 10 {
		cut := rand.Perm(7)[:3]
		for _, id := range cut {
			cluster.network.Disconnect(id)
		}
		cluster.checkOneLeader()
		for _, id := range cut {
			cluster.network.Connect(id)
		}
	}
	cluster.checkOneLeader()
}

type heldVote struct {
	args    RequestVoteArgs
	replyCh chan RequestVoteReply
}

type holdingTransport struct {
	votes chan heldVote
}

func (transport *holdingTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	held := heldVote{args: args, replyCh: make(chan RequestVoteReply, 1)}
	transport.votes <- held
	select {
	case reply := <-held.replyCh:
		return reply, nil
	case <-ctx.Done():
		return RequestVoteReply{}, ctx.Err()
	}
}

func (transport *holdingTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, errUnreachable
}

func (transport *holdingTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return InstallSnapshotReply{}, errUnreachable
}

func receiveVoteRequest(t *testing.T, transport *holdingTransport) heldVote {
	t.Helper()
	select {
	case held := <-transport.votes:
		return held
	case <-time.After(time.Second):
		t.Fatal("campaign sent no RequestVote within 1s")
		return heldVote{}
	}
}

func TestElectionStartsCandidacy(t *testing.T) {
	transport := &holdingTransport{votes: make(chan heldVote, 10)}
	node := mustNode(NewNode(DefaultConfig(0, threePeers), transport, NewMemoryPersister(), nil))
	node.currentTerm = 3
	before := node.electionDeadline
	node.campaign()

	node.mu.Lock()
	defer node.mu.Unlock()
	if node.role != Candidate || node.currentTerm != 4 || node.votedFor != 0 {
		t.Fatalf("after campaign: role=%v term=%d votedFor=%d, want candidate, 4, 0", node.role, node.currentTerm, node.votedFor)
	}
	if node.electionDeadline == before {
		t.Fatal("campaign did not reset the election deadline")
	}
}

func TestStaleVoteReplyIgnored(t *testing.T) {
	transport := &holdingTransport{votes: make(chan heldVote, 10)}
	node := mustNode(NewNode(DefaultConfig(0, threePeers), transport, NewMemoryPersister(), nil))

	node.campaign()
	staleRequests := []heldVote{receiveVoteRequest(t, transport), receiveVoteRequest(t, transport)}

	node.campaign()
	freshRequests := []heldVote{receiveVoteRequest(t, transport), receiveVoteRequest(t, transport)}

	for _, held := range staleRequests {
		held.replyCh <- RequestVoteReply{Term: held.args.Term, VoteGranted: true}
	}
	time.Sleep(50 * time.Millisecond)
	if _, isLeader := node.State(); isLeader {
		t.Fatal("became leader in term 2 using votes granted for the term-1 election")
	}

	freshRequests[0].replyCh <- RequestVoteReply{Term: freshRequests[0].args.Term, VoteGranted: true}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if term, isLeader := node.State(); isLeader {
			if term != 2 {
				t.Fatalf("leader in term %d, want 2", term)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("did not become leader after a real majority (self + 1) in term 2")
}

func (transport *holdingTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	return ReadIndexReply{}, errUnreachable
}
