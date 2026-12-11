package raft

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type countingTransport struct {
	delivered atomic.Int64
}

func (transport *countingTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	transport.delivered.Add(1)
	return RequestVoteReply{VoteGranted: true}, nil
}

func (transport *countingTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	transport.delivered.Add(1)
	return AppendEntriesReply{Success: true}, nil
}

func (transport *countingTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	transport.delivered.Add(1)
	return InstallSnapshotReply{}, nil
}

func TestFaultyDropRate(t *testing.T) {
	inner := &countingTransport{}
	faulty := NewFaultyTransport(inner, Faults{DropRate: 0.1}, 1)
	failures := 0
	for range 10000 {
		if _, err := faulty.AppendEntries(context.Background(), 1, AppendEntriesArgs{}); err != nil {
			failures++
		}
	}
	if failures < 800 || failures > 1200 {
		t.Fatalf("%d of 10000 calls failed, want about 1000 at DropRate 0.1", failures)
	}
	if delivered := inner.delivered.Load(); delivered < 9300 || delivered > 9700 {
		t.Fatalf("%d requests reached the peer, want about 9500 (half the drops lose the reply, not the request)", delivered)
	}
}

func TestFaultyReplyLostAfterHandlerRan(t *testing.T) {
	inner := &countingTransport{}
	faulty := NewFaultyTransport(inner, Faults{DropRate: 1}, 2)
	for range 200 {
		if _, err := faulty.RequestVote(context.Background(), 1, RequestVoteArgs{}); err == nil {
			t.Fatal("a call succeeded at DropRate 1")
		}
	}
	if inner.delivered.Load() == 0 {
		t.Fatal("no request ever reached the peer: lost replies (handler ran, answer lost) are never simulated")
	}
}

func TestFaultyLateRequestStillDelivered(t *testing.T) {
	inner := &countingTransport{}
	faulty := NewFaultyTransport(inner, Faults{LongDelayRate: 1, LongDelay: 100 * time.Millisecond}, 3)
	delivered := false
	for range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		faulty.AppendEntries(ctx, 1, AppendEntriesArgs{})
		cancel()
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if inner.delivered.Load() > 0 {
			delivered = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !delivered {
		t.Fatal("a request whose sender gave up was never delivered: late, out-of-order arrivals are not simulated")
	}
}

func (transport *countingTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	transport.delivered.Add(1)
	return ReadIndexReply{}, nil
}
