package raft

import (
	"errors"
	"slices"
	"time"
)

var errDriftTooLarge = errors.New("raft: MaxClockDrift must be shorter than ElectionTimeoutMin when LeaseReads is on")

type heartbeatSend struct {
	at    time.Time
	round uint64
}

func checkLeaseConfig(config Config) error {
	if config.LeaseReads && (config.MaxClockDrift < 0 || config.MaxClockDrift >= config.ElectionTimeoutMin) {
		return errDriftTooLarge
	}
	return nil
}

func (node *Node) leaseDuration() time.Duration {
	return node.config.ElectionTimeoutMin - node.config.MaxClockDrift
}

func (node *Node) noteAck(peerID int, sent heartbeatSend) {
	if sent.at.After(node.ackedSendTime[peerID]) {
		node.ackedSendTime[peerID] = sent.at
	}
	if sent.round > node.ackedRound[peerID] {
		node.ackedRound[peerID] = sent.round
		node.signalReadAcks()
	}
}

func (node *Node) leaseExpiry() time.Time {
	if !node.config.LeaseReads || node.role != Leader {
		return time.Time{}
	}
	sends := make([]time.Time, 0, len(node.config.Peers))
	for _, peerID := range node.otherPeers() {
		sends = append(sends, node.ackedSendTime[peerID])
	}
	slices.SortFunc(sends, func(first, second time.Time) int { return second.Compare(first) })
	othersNeeded := node.majority() - 1
	if othersNeeded == 0 {
		return node.now().Add(node.leaseDuration())
	}
	oldestOfMajority := sends[othersNeeded-1]
	if oldestOfMajority.IsZero() {
		return time.Time{}
	}
	return oldestOfMajority.Add(node.leaseDuration())
}

func (node *Node) committedInCurrentTerm() bool {
	return node.termAt(node.commitIndex) == node.currentTerm
}

func (node *Node) leaseValid(term int) bool {
	return node.role == Leader && node.currentTerm == term && node.committedInCurrentTerm() && node.now().Before(node.leaseExpiry())
}

// LeaseRead reports the commit index a lease read may serve, and whether this leader holds a lease right now.
func (node *Node) LeaseRead() (index, term int, held bool) {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.commitIndex, node.currentTerm, node.leaseValid(node.currentTerm)
}

// LeaseHeld reports whether this node still leads in term and still holds its lease.
func (node *Node) LeaseHeld(term int) bool {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.leaseValid(term)
}

// HoldsLease reports whether this node is a leader holding a lease now.
func (node *Node) HoldsLease() bool {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.leaseValid(node.currentTerm)
}
