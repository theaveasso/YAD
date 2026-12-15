package kvraft

import (
	"fmt"
	"testing"

	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
)

func applyAt(t *testing.T, server *Server, index int, command Command) {
	t.Helper()
	encoded, err := encodeCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	server.applyMessage(raft.ApplyMsg{Index: index, Command: encoded})
}

func TestKVDuplicateRetryAppliedOnce(t *testing.T) {
	store := memstore.New()
	server := NewServer(nil, store, make(chan raft.ApplyMsg), raft.NewMemoryPersister(), ServerOptions{})
	t.Cleanup(server.Close)

	applyAt(t, server, 1, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("1"), ClientID: 7, Sequence: 1})
	applyAt(t, server, 2, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("2"), ClientID: 9, Sequence: 1})
	applyAt(t, server, 3, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("1"), ClientID: 7, Sequence: 1})

	if value, _ := storedValue(store, "x"); string(value) != "2" {
		t.Fatalf("x = %q, want \"2\": client 7's retry of sequence 1 was applied a second time and overwrote client 9's write", value)
	}

	applyAt(t, server, 4, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("3"), ClientID: 7, Sequence: 2})
	if value, _ := storedValue(store, "x"); string(value) != "3" {
		t.Fatalf("x = %q, want \"3\": client 7's next request (sequence 2) must still be applied", value)
	}
}

func TestKVNoClientIDIsNeverDeduplicated(t *testing.T) {
	store := memstore.New()
	server := NewServer(nil, store, make(chan raft.ApplyMsg), raft.NewMemoryPersister(), ServerOptions{})
	t.Cleanup(server.Close)
	applyAt(t, server, 1, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("1")})
	applyAt(t, server, 2, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("2")})
	if value, _ := storedValue(store, "x"); string(value) != "2" {
		t.Fatalf("x = %q, want \"2\": requests without a client ID must never be treated as duplicates", value)
	}
}

func TestKVRestartAll(t *testing.T) {
	cluster := newTestCluster(t)
	clerk := NewClerk(cluster.currentServers)
	for number := range 20 {
		if err := clerk.Put([]byte(fmt.Sprintf("k%d", number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range cluster.peers {
		cluster.crash(id)
	}
	for _, id := range cluster.peers {
		cluster.restart(id)
	}
	for number := range 20 {
		value, err := clerk.Get([]byte(fmt.Sprintf("k%d", number)))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("after restarting every server, k%d = %q, %v", number, value, err)
		}
	}
}

func TestKVSnapshotSize(t *testing.T) {
	const limit = 1000
	cluster := newTestClusterWith(t, 3, ServerOptions{MaxRaftStateBytes: limit})
	clerk := NewClerk(cluster.currentServers)
	for number := range 300 {
		if err := clerk.Put([]byte(fmt.Sprintf("k%d", number%10)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatal(err)
		}
	}
	for id, persister := range cluster.persisters {
		if size := persister.StateSize(); size > 8*limit {
			t.Fatalf("node %d Raft state is %d bytes with MaxRaftStateBytes %d: the server is not snapshotting", id, size, limit)
		}
	}
}

func TestKVSnapshotRestart(t *testing.T) {
	cluster := newTestClusterWith(t, 3, ServerOptions{MaxRaftStateBytes: 1000})
	clerk := NewClerk(cluster.currentServers)
	for number := range 200 {
		if err := clerk.Put([]byte(fmt.Sprintf("k%d", number%20)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatal(err)
		}
	}
	if snapshot, _ := cluster.persisters[0].ReadSnapshot(); len(snapshot) == 0 {
		t.Fatal("no snapshot was taken")
	}
	for _, id := range cluster.peers {
		cluster.crash(id)
	}
	for _, id := range cluster.peers {
		cluster.restart(id)
	}
	for number := 180; number < 200; number++ {
		value, err := clerk.Get([]byte(fmt.Sprintf("k%d", number%20)))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("after restart from snapshots (fresh empty stores), k%d = %q, %v; want %d", number%20, value, err, number)
		}
	}
}

func storedValue(store *memstore.Store, key string) ([]byte, error) {
	return newestStored(store, key)
}

func TestAnEmptyEntryWakesTheRequestItDisplaced(t *testing.T) {
	server := NewServer(nil, memstore.New(), make(chan raft.ApplyMsg), raft.NewMemoryPersister(), ServerOptions{})
	t.Cleanup(server.Close)
	waiter := make(chan applyResult, 1)
	server.mu.Lock()
	server.waiters[1] = waiter
	server.mu.Unlock()
	server.applyMessage(raft.ApplyMsg{Index: 1})
	select {
	case result := <-waiter:
		if result.requestID != 0 {
			t.Fatalf("woken with request %d, want none: a new leader's empty entry answers no request", result.requestID)
		}
	default:
		t.Fatal("a request whose index went to a new leader's empty entry was left waiting for its timeout instead of hearing it lost leadership")
	}
}
