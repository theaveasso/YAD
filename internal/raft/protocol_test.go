package raft

import "testing"

func TestLeaderKnowsWhenEveryPeerSpeaksAProtocolLevel(t *testing.T) {
	leader := newClockedLeader(t, newManualClock(), DefaultConfig(0, threePeers), 1, 1)
	reply := func(peerID, protocol int) {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		args := AppendEntriesArgs{Term: leader.currentTerm, LeaderID: 0}
		leader.handleAppendEntriesReply(peerID, args, AppendEntriesReply{Term: leader.currentTerm, Success: true, Protocol: protocol}, heartbeatSend{})
	}
	leader.mu.Lock()
	leader.currentTerm = 2
	leader.becomeLeader()
	leader.mu.Unlock()
	if leader.PeersSpeak(ProtocolLevel) {
		t.Fatal("no peer has answered yet")
	}
	reply(1, ProtocolLevel)
	reply(2, 0)
	if leader.PeersSpeak(ProtocolLevel) {
		t.Fatal("peer 2 answered like an older build (no protocol level)")
	}
	reply(2, ProtocolLevel)
	if !leader.PeersSpeak(ProtocolLevel) {
		t.Fatal("every peer answered with the protocol level")
	}
	leader.mu.Lock()
	leader.currentTerm = 3
	leader.becomeLeader()
	leader.mu.Unlock()
	if leader.PeersSpeak(ProtocolLevel) {
		t.Fatal("a new term must hear from every peer again")
	}
}

func TestEveryAppendEntriesReplyCarriesTheProtocolLevel(t *testing.T) {
	follower := newClockedLeader(t, newManualClock(), DefaultConfig(1, threePeers), 1, 1)
	follower.mu.Lock()
	follower.currentTerm = 5
	follower.mu.Unlock()
	for _, args := range []AppendEntriesArgs{{Term: 4, LeaderID: 0}, {Term: 5, LeaderID: 0}} {
		if reply := follower.HandleAppendEntries(args); reply.Protocol != ProtocolLevel {
			t.Fatalf("reply to term %d carries protocol %d, want %d", args.Term, reply.Protocol, ProtocolLevel)
		}
	}
}
