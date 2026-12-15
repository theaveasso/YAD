package raft

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

func TestACommandIsAppliedWithoutWaitingForATick(t *testing.T) {
	cluster := newTestCluster(t, 3)
	leader := cluster.checkOneLeader()
	cluster.one("warm up", 3)

	const commands = 20
	started := time.Now()
	for number := range commands {
		command := fmt.Sprintf("command %d", number)
		index, _, isLeader := cluster.node(leader).Propose([]byte(command))
		if !isLeader {
			t.Skip("leadership moved during the test")
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			if count, applied := cluster.committedCount(index); count >= 1 && applied == command {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("command %d was not applied within 2 s", number)
			}
			runtime.Gosched()
		}
	}
	if took := time.Since(started); took > 150*time.Millisecond {
		t.Fatalf("%d commands one after another took %v (%v each); each waited for a %v tick to be sent or applied", commands, took, took/commands, tickInterval)
	}
}
