package raft

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotLeader      = errors.New("raft: not the leader")
	ErrNoLeader       = errors.New("raft: no leader to ask for a read index")
	ErrLeaderNotReady = errors.New("raft: the leader has not committed an entry of its own term yet")
)

// ReadIndex returns an index such that a state machine that has applied it reflects every write committed before the call.
// A leader confirms it still leads with one heartbeat round; a follower asks its leader.
func (node *Node) ReadIndex(ctx context.Context) (int, error) {
	node.mu.Lock()
	if node.role == Leader {
		node.mu.Unlock()
		return node.leaderReadIndex(ctx)
	}
	leaderID, term := node.leaderID, node.currentTerm
	node.mu.Unlock()
	if leaderID < 0 || leaderID == node.config.ID {
		return 0, ErrNoLeader
	}
	reply, err := node.transport.ReadIndex(ctx, leaderID, ReadIndexArgs{Term: term})
	switch {
	case err != nil:
		return 0, err
	case reply.NotReady:
		return 0, ErrLeaderNotReady
	case !reply.Ok:
		return 0, ErrNoLeader
	}
	return reply.Index, nil
}

func (node *Node) HandleReadIndex(args ReadIndexArgs) ReadIndexReply {
	ctx, cancel := context.WithTimeout(context.Background(), node.config.ElectionTimeoutMax)
	defer cancel()
	index, err := node.leaderReadIndex(ctx)
	node.mu.Lock()
	term := node.currentTerm
	node.mu.Unlock()
	return ReadIndexReply{Term: term, Index: index, Ok: err == nil, NotReady: errors.Is(err, ErrLeaderNotReady)}
}

func (node *Node) leaderReadIndex(ctx context.Context) (int, error) {
	node.mu.Lock()
	if node.role != Leader {
		node.mu.Unlock()
		return 0, ErrNotLeader
	}
	if !node.committedInCurrentTerm() {
		node.mu.Unlock()
		return 0, ErrLeaderNotReady
	}
	index, term := node.commitIndex, node.currentTerm
	round := node.readRound + 1
	node.mu.Unlock()

	for {
		node.mu.Lock()
		if node.role != Leader || node.currentTerm != term {
			node.mu.Unlock()
			return 0, ErrNotLeader
		}
		if node.roundAcked(round) {
			node.mu.Unlock()
			return index, nil
		}
		if node.readRound < round && !node.readRoundInFlight() {
			node.readRound = round
			node.readRoundStarted = node.now()
			peers := node.otherPeers()
			node.mu.Unlock()
			for _, peerID := range peers {
				go node.sendReadHeartbeat(peerID, round)
			}
			continue
		}
		if node.readAcks == nil {
			node.readAcks = make(chan struct{})
		}
		acks := node.readAcks
		node.mu.Unlock()
		select {
		case <-acks:
		case <-time.After(node.config.HeartbeatInterval):
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-node.stopCh:
			return 0, ErrNotLeader
		}
	}
}

func (node *Node) readRoundInFlight() bool {
	return !node.roundAcked(node.readRound) && node.now().Sub(node.readRoundStarted) < 2*node.config.HeartbeatInterval
}

func (node *Node) sendReadHeartbeat(peerID int, round uint64) {
	node.mu.Lock()
	if node.role != Leader {
		node.mu.Unlock()
		return
	}
	previous := min(max(node.nextIndex[peerID]-1, node.snapshotIndex), node.lastIndex())
	args := AppendEntriesArgs{
		Term:         node.currentTerm,
		LeaderID:     node.config.ID,
		PrevLogIndex: previous,
		PrevLogTerm:  node.termAt(previous),
		LeaderCommit: node.commitIndex,
	}
	sent := heartbeatSend{at: node.now(), round: round}
	node.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*node.config.HeartbeatInterval)
	reply, err := node.transport.AppendEntries(ctx, peerID, args)
	cancel()
	if err != nil {
		return
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if reply.Success || reply.Term > node.currentTerm {
		node.handleAppendEntriesReply(peerID, args, reply, sent)
		return
	}
	if node.role == Leader && node.currentTerm == args.Term {
		node.lastReply[peerID] = node.now()
		node.noteAck(peerID, sent)
	}
}

func (node *Node) roundAcked(round uint64) bool {
	acked := 1
	for _, peerID := range node.otherPeers() {
		if node.ackedRound[peerID] >= round {
			acked++
		}
	}
	return acked >= node.majority()
}

func (node *Node) signalReadAcks() {
	if node.readAcks != nil {
		close(node.readAcks)
		node.readAcks = nil
	}
}
