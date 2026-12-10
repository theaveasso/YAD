package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestPersistVoteSurvivesRestart(t *testing.T) {
	persister := NewMemoryPersister()
	beforeCrash := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if reply := beforeCrash.HandleRequestVote(requestVote(5, 1, 0, 0)); !reply.VoteGranted {
		t.Fatal("setup: vote for candidate 1 in term 5 was refused")
	}

	afterRestart := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if term, _ := afterRestart.State(); term != 5 {
		t.Fatalf("term after restart = %d, want 5", term)
	}
	if reply := afterRestart.HandleRequestVote(requestVote(5, 2, 0, 0)); reply.VoteGranted {
		t.Fatal("voted twice in term 5 after a restart: votedFor was not persisted")
	}
}

func TestPersistLogSurvivesRestart(t *testing.T) {
	persister := NewMemoryPersister()
	beforeCrash := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if reply := beforeCrash.HandleAppendEntries(appendRequest(2, 0, 0, []int{1, 1, 2}, 0)); !reply.Success {
		t.Fatal("setup: append refused")
	}

	afterRestart := mustNode(NewNode(DefaultConfig(0, threePeers), nil, persister, nil))
	if got := logTerms(afterRestart); !slices.Equal(got, []int{1, 1, 2}) {
		t.Fatalf("log terms after restart = %v, want [1 1 2]", got)
	}
}

func TestPersistBasic(t *testing.T) {
	cluster := newTestCluster(t, 3)
	cluster.checkOneLeader()
	if index := cluster.one("first", 3); index != 1 {
		t.Fatalf("first index = %d", index)
	}

	for _, id := range cluster.peers {
		cluster.crash(id)
	}
	for _, id := range cluster.peers {
		cluster.restart(id)
	}
	if index := cluster.one("after-restart-all", 3); index != 2 {
		t.Fatalf("after restarting every node the command landed at index %d, want 2: the log was not persisted", index)
	}

	leader := cluster.checkOneLeader()
	cluster.restart(leader)
	if index := cluster.one("after-restart-leader", 3); index != 3 {
		t.Fatalf("index = %d, want 3", index)
	}
}

func TestPersistMore(t *testing.T) {
	cluster := newTestCluster(t, 5)
	for round := range 5 {
		victims := rand.Perm(5)[:2]
		for _, id := range victims {
			cluster.crash(id)
		}
		cluster.one(fmt.Sprintf("round-%d-with-three", round), 3)
		for _, id := range victims {
			cluster.restart(id)
		}
		cluster.one(fmt.Sprintf("round-%d-with-five", round), 5)
	}
}

func TestFigure8(t *testing.T) {
	cluster := newTestCluster(t, 5)
	cluster.one("start", 1)

	nodesUp := 5
	for range 100 {
		leader := -1
		for _, id := range cluster.peers {
			if cluster.crashed[id] {
				continue
			}
			if _, _, isLeader := cluster.nodes[id].Propose([]byte(fmt.Sprint(rand.Int()))); isLeader {
				leader = id
			}
		}

		if rand.IntN(1000) < 100 {
			time.Sleep(time.Duration(rand.IntN(250)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.IntN(13)) * time.Millisecond)
		}

		if leader != -1 {
			cluster.crash(leader)
			nodesUp--
		}
		if nodesUp < 3 {
			candidate := rand.IntN(5)
			if cluster.crashed[candidate] {
				cluster.restart(candidate)
				nodesUp++
			}
		}
	}

	for _, id := range cluster.peers {
		if cluster.crashed[id] {
			cluster.restart(id)
		}
	}
	cluster.one("end", 5)
}
