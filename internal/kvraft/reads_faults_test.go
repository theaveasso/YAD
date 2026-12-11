package kvraft

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/raft"
)

type pathCounts struct {
	served  [4]atomic.Int64
	cluster atomic.Pointer[testCluster]
}

func (counts *pathCounts) mixedReads(cluster *testCluster, clerk *Clerk) func(key []byte) ([]byte, error) {
	counts.cluster.Store(cluster)
	return func(key []byte) ([]byte, error) {
		choice := rand.IntN(len(readModes))
		var value []byte
		var err error
		if readModes[choice] == ReadFollower {
			servers := cluster.currentServers()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			value, err = servers[rand.IntN(len(servers))].Execute(ctx, Command{Operation: OperationGet, Key: key, Read: ReadFollower})
			cancel()
		} else {
			clerk.ReadMode = readModes[choice]
			value, err = clerk.Get(key)
		}
		if err == nil {
			counts.served[choice].Add(1)
		}
		return value, err
	}
}

func TestLinearizableOnEveryReadPathUnderFaults(t *testing.T) {
	counts := &pathCounts{}
	history, events := runNemesisWorkloadWith(t, ServerOptions{MaxRaftStateBytes: 1000}, counts.mixedReads, true, nemesisDuration())
	result := linearizability.Check(linearizability.KVModel, history, 10*time.Second)
	leaderKills := 0
	for _, event := range events {
		if len(event) > 12 && event[:12] == "crash leader" {
			leaderKills++
		}
	}
	t.Logf("%d operations, %d nemesis events (%d leader kills); reads served: log %d, readindex %d, lease %d, follower %d; result %v",
		len(history), len(events), leaderKills, counts.served[0].Load(), counts.served[1].Load(), counts.served[2].Load(), counts.served[3].Load(), result)
	if result != linearizability.Ok {
		t.Fatalf("history is %v; saved to %s", result, saveHistory(t, history, events))
	}
	servedFromLeases := int64(0)
	cluster := counts.cluster.Load()
	cluster.mu.Lock()
	for _, server := range cluster.everStarted {
		servedFromLeases += server.reads.count(OperationGet, pathLease)
	}
	cluster.mu.Unlock()
	t.Logf("reads the servers answered from a lease: %d", servedFromLeases)
	if servedFromLeases == 0 {
		t.Fatal("no read was answered from a lease: the test cannot catch a broken lease")
	}
}

func followerReadsOnAnyReplica(cluster *testCluster, clerk *Clerk) func(key []byte) ([]byte, error) {
	return func(key []byte) ([]byte, error) {
		servers := cluster.currentServers()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return servers[rand.IntN(len(servers))].Execute(ctx, Command{Operation: OperationGet, Key: key, Read: ReadFollower})
	}
}

func TestCheckerCatchesFollowerReadsWithoutReadIndex(t *testing.T) {
	options := ServerOptions{MaxRaftStateBytes: 1000, followerReadsSkipReadIndex: true}
	for attempt := 1; attempt <= 5; attempt++ {
		history, _ := runNemesisWorkload(t, options, followerReadsOnAnyReplica, 2*time.Second)
		result := linearizability.Check(linearizability.KVModel, history, 10*time.Second)
		t.Logf("attempt %d: %d operations, result %v", attempt, len(history), result)
		if result == linearizability.Illegal {
			return
		}
	}
	t.Fatal("followers that skip ReadIndex never produced an illegal history: the checker cannot see a follower serving stale state")
}

type liarClock struct {
	mu       sync.Mutex
	frozen   bool
	frozenAt time.Time
	ahead    time.Duration
}

func (clock *liarClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	if clock.frozen {
		return clock.frozenAt
	}
	return time.Now().Add(clock.ahead)
}

func (clock *liarClock) jump(by time.Duration) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.ahead += by
}

func (clock *liarClock) freeze() {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.frozen, clock.frozenAt = true, time.Now()
}

func (clock *liarClock) thaw() {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.frozen = false
}

func readAfterTheLeaderIsCutOff(t *testing.T, mode string, clockLies bool) (string, error) {
	clocks := map[int]*liarClock{0: {}, 1: {}, 2: {}}
	cluster := newTestClusterConfigured(t, 3, ServerOptions{}, func(config *raft.Config) {
		config.Clock = clocks[config.ID].Now
	})
	key := []byte("k")
	if err := NewClerk(cluster.currentServers).Put(key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	oldLeaderID := cluster.leader()
	oldLeader := cluster.servers[oldLeaderID]
	for {
		waitForLease(t, oldLeader)
		if !clockLies {
			break
		}
		clocks[oldLeaderID].freeze()
		if oldLeader.node.HoldsLease() {
			break
		}
		clocks[oldLeaderID].thaw()
	}

	var others []int
	for _, id := range cluster.peers {
		if id != oldLeaderID {
			others = append(others, id)
		}
	}
	cluster.network.Partition([]int{oldLeaderID}, others)
	newLeaderID := cluster.leader(others...)
	majority := NewClerk(func() []*Server {
		return []*Server{cluster.servers[newLeaderID], cluster.servers[others[0]], cluster.servers[others[1]]}
	})
	if err := majority.Put(key, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if !clockLies && oldLeader.node.HoldsLease() {
		t.Fatal("with an honest clock the old leader still held its lease after a new leader committed a write")
	}
	value, err := readWith(oldLeader, mode, string(key))
	t.Logf("%s read on the old leader (clock lies: %v): %q, %v; lease held: %v", mode, clockLies, value, err, oldLeader.node.HoldsLease())
	return value, err
}

func TestLeaseReadIsStaleWhenTheClockLies(t *testing.T) {
	t.Run("lease, frozen clock: stale", func(t *testing.T) {
		if value, err := readAfterTheLeaderIsCutOff(t, ReadLease, true); err != nil || value != "old" {
			t.Fatalf("got %q, %v; want the stale value \"old\": a leader whose clock stopped still trusts its lease", value, err)
		}
	})
	t.Run("readindex, frozen clock: no answer", func(t *testing.T) {
		if value, err := readAfterTheLeaderIsCutOff(t, ReadIndexed, true); err == nil {
			t.Fatalf("got %q: ReadIndex answered without a majority", value)
		}
	})
	t.Run("lease, honest clock: no stale value", func(t *testing.T) {
		if value, err := readAfterTheLeaderIsCutOff(t, ReadLease, false); err == nil {
			t.Fatalf("got %q: the lease should have run out before the new leader was elected", value)
		}
	})
}

func leaseReadAfterAnEarlyElection(t *testing.T, keepVotePromise bool) (string, error) {
	t.Helper()
	clocks := map[int]*liarClock{0: {}, 1: {}, 2: {}}
	cluster := newTestClusterConfigured(t, 3, ServerOptions{}, func(config *raft.Config) {
		config.Clock = clocks[config.ID].Now
		config.ElectionTimeoutMin, config.ElectionTimeoutMax = time.Second, 2*time.Second
		config.UnsafeSkipVotePromise = !keepVotePromise
	})
	key := []byte("k")
	if err := NewClerk(cluster.currentServers).Put(key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	oldLeaderID := cluster.leader()
	oldLeader := cluster.servers[oldLeaderID]
	waitForLease(t, oldLeader)
	var others []int
	for _, id := range cluster.peers {
		if id != oldLeaderID {
			others = append(others, id)
		}
	}
	challengerID := others[0]
	cluster.network.Partition([]int{oldLeaderID}, others)
	clocks[challengerID].jump(10 * time.Second)

	majority := NewClerk(func() []*Server { return []*Server{cluster.servers[others[0]], cluster.servers[others[1]]} })
	if err := majority.Put(key, []byte("new")); err != nil {
		t.Fatal(err)
	}
	heldWhenTheNewValueCommitted := oldLeader.node.HoldsLease()
	value, err := readWith(oldLeader, ReadLease, string(key))
	t.Logf("vote promise kept: %v; old leader held its lease when \"new\" committed: %v; lease read on it: %q, %v", keepVotePromise, heldWhenTheNewValueCommitted, value, err)
	if keepVotePromise && heldWhenTheNewValueCommitted {
		t.Fatal("a new leader committed while the old one still held its lease, with the vote promise kept")
	}
	return value, err
}

func TestLeaseReadIsStaleWithoutTheVotePromise(t *testing.T) {
	t.Run("promise dropped: stale", func(t *testing.T) {
		if value, err := leaseReadAfterAnEarlyElection(t, false); err != nil || value != "old" {
			t.Fatalf("got %q, %v; want the stale \"old\": without the promise a voter elects a challenger while the old leader's lease runs", value, err)
		}
	})
	t.Run("promise kept: no stale value", func(t *testing.T) {
		if value, err := leaseReadAfterAnEarlyElection(t, true); err == nil {
			t.Fatalf("got %q: the old leader answered from a lease after a new leader was elected", value)
		}
	})
}
