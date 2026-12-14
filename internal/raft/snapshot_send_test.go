package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type slowLinkTransport struct {
	Transport
	bytesPerSecond int
	sends          *atomic.Int64
}

func (link slowLinkTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	if link.sends != nil {
		link.sends.Add(1)
	}
	transfer := time.Duration(len(args.Data)) * time.Second / time.Duration(link.bytesPerSecond)
	select {
	case <-time.After(transfer):
		return InstallSnapshotReply{Term: args.Term}, nil
	case <-ctx.Done():
		return InstallSnapshotReply{}, ctx.Err()
	}
}

func leaderWithSnapshot(t *testing.T, size int, link slowLinkTransport) *Node {
	t.Helper()
	persister := NewMemoryPersister()
	if err := persister.Save(nil, make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	leader := mustNode(NewNode(DefaultConfig(0, threePeers), link, persister, nil))
	leader.mu.Lock()
	defer leader.mu.Unlock()
	leader.currentTerm = 2
	leader.snapshotIndex, leader.snapshotTerm = 100, 2
	leader.log = []LogEntry{{Term: 2}}
	leader.becomeLeader()
	return leader
}

func TestALargeSnapshotGetsTimeToArrive(t *testing.T) {
	leader := leaderWithSnapshot(t, 8<<20, slowLinkTransport{bytesPerSecond: 20 << 20})

	leader.sendSnapshotTo(1)

	leader.mu.Lock()
	defer leader.mu.Unlock()
	if leader.matchIndex[1] != 100 {
		t.Fatalf("after sending an 8 MB snapshot over a 20 MB/s link, the follower's match index is %d, want 100: the leader gave up before it could arrive", leader.matchIndex[1])
	}
}

func TestOnlyOneSnapshotIsInFlightToAPeer(t *testing.T) {
	var sends atomic.Int64
	leader := leaderWithSnapshot(t, 1<<20, slowLinkTransport{bytesPerSecond: 10 << 20, sends: &sends})
	var heartbeats sync.WaitGroup
	for range 5 {
		heartbeats.Go(func() { leader.sendSnapshotTo(1) })
		time.Sleep(10 * time.Millisecond)
	}
	heartbeats.Wait()
	if count := sends.Load(); count != 1 {
		t.Fatalf("5 heartbeats during one snapshot transfer started %d transfers, want 1", count)
	}
}
