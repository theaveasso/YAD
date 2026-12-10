package raft

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUnreliableAgree(t *testing.T) {
	cluster := newTestCluster(t, 5)
	cluster.setUnreliable(true)
	var workers sync.WaitGroup
	for round := range 4 {
		for worker := range 5 {
			workers.Go(func() {
				cluster.oneWithin(fmt.Sprintf("round-%d-worker-%d", round, worker), 1, 15*time.Second)
			})
		}
		cluster.oneWithin(fmt.Sprintf("round-%d", round), 1, 15*time.Second)
	}
	workers.Wait()
	cluster.setUnreliable(false)
	cluster.oneWithin("reliable-again", 5, 10*time.Second)
}

func TestFigure8Unreliable(t *testing.T) {
	cluster := newTestCluster(t, 5)
	cluster.setUnreliable(true)
	cluster.oneWithin("start", 1, 10*time.Second)

	nodesUp := 5
	for range 300 {
		leader := -1
		for _, id := range cluster.peers {
			_, _, isLeader := cluster.node(id).Propose([]byte(fmt.Sprint(rand.Int())))
			if isLeader && cluster.network.IsConnected(id) {
				leader = id
			}
		}

		if rand.IntN(1000) < 100 {
			time.Sleep(time.Duration(rand.IntN(200)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.IntN(13)) * time.Millisecond)
		}

		if leader != -1 && rand.IntN(1000) < 500 {
			cluster.network.Disconnect(leader)
			nodesUp--
		}
		if nodesUp < 3 {
			candidate := rand.IntN(5)
			if !cluster.network.IsConnected(candidate) {
				cluster.network.Connect(candidate)
				nodesUp++
			}
		}
	}

	cluster.setUnreliable(false)
	for _, id := range cluster.peers {
		cluster.network.Connect(id)
	}
	cluster.oneWithin("end", 5, 15*time.Second)
}

func TestUnreliableChurn(t *testing.T) {
	cluster := newTestCluster(t, 5)
	cluster.setUnreliable(true)

	var stop atomic.Bool
	var proposers sync.WaitGroup
	for client := range 3 {
		proposers.Go(func() {
			for number := 0; !stop.Load(); number++ {
				for _, id := range cluster.peers {
					cluster.node(id).Propose([]byte(fmt.Sprintf("client-%d-%d", client, number)))
				}
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			}
		})
	}

	churnUntil := time.Now().Add(5 * time.Second)
	for time.Now().Before(churnUntil) {
		victim := rand.IntN(5)
		switch rand.IntN(4) {
		case 0:
			cluster.crash(victim)
		case 1:
			if cluster.crashed[victim] {
				cluster.restart(victim)
			}
		case 2:
			if !cluster.crashed[victim] {
				cluster.network.Disconnect(victim)
			}
		case 3:
			if !cluster.crashed[victim] {
				cluster.network.Connect(victim)
			}
		}
		time.Sleep(time.Duration(50+rand.IntN(150)) * time.Millisecond)
	}
	stop.Store(true)
	proposers.Wait()

	cluster.setUnreliable(false)
	for _, id := range cluster.peers {
		if cluster.crashed[id] {
			cluster.restart(id)
		}
		cluster.network.Connect(id)
	}
	finalIndex := cluster.oneWithin("after-churn", 5, 15*time.Second)
	for index := 1; index <= finalIndex; index++ {
		if count, _ := cluster.committedCount(index); count != 5 {
			t.Fatalf("index %d applied on %d of 5 nodes after healing", index, count)
		}
	}
}
