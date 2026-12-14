package kvraft

import (
	"errors"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

var errInjectedDisk = errors.New("injected disk error")

type failingStore struct {
	*memstore.Store
	failWrites bool
	failReads  bool
}

func (store *failingStore) Put(key, value []byte) error {
	if store.failWrites {
		return errInjectedDisk
	}
	return store.Store.Put(key, value)
}

func (store *failingStore) First(start, end []byte) (kv.KV, bool, error) {
	if store.failReads {
		return kv.KV{}, false, errInjectedDisk
	}
	return store.Store.First(start, end)
}

func newFailingStoreServer() (*Server, *failingStore) {
	server := newStandaloneBareServer()
	store := &failingStore{Store: memstore.New()}
	server.store = store
	return server, store
}

func applyExpectingStop(t *testing.T, server *Server, command Command) (stopped bool) {
	t.Helper()
	defer func() {
		stopped = recover() != nil
	}()
	server.applyCommand(command)
	return false
}

func TestFailedWriteDuringApplyStopsTheReplica(t *testing.T) {
	server, store := newFailingStoreServer()
	store.failWrites = true
	command := Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("1"), ClientID: 7, Sequence: 1}
	if !applyExpectingStop(t, server, command) {
		t.Fatal("a put whose write failed was answered and the replica kept applying: it now lacks a write its peers have")
	}
}

func TestFailedWriteIsNotRecordedAsApplied(t *testing.T) {
	server, store := newFailingStoreServer()
	store.failWrites = true
	applyExpectingStop(t, server, Command{Operation: OperationPut, Key: []byte("x"), Value: []byte("1"), ClientID: 7, Sequence: 1})
	if sequence := server.state.LastSequence[shardctrl.ShardOf([]byte("x"))][7]; sequence != 0 {
		t.Fatalf("the duplicate table records client 7 at sequence %d for a write that never reached the store: its retry would be skipped", sequence)
	}
}

func TestFailedReadDuringCommitCheckStopsTheReplica(t *testing.T) {
	server, store := newFailingStoreServer()
	snapshot := begin(t, server)
	store.failReads = true
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSnapshot, ClientID: 7, Sequence: 1,
		Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}}}
	if !applyExpectingStop(t, server, command) {
		t.Fatal("a commit whose conflict check could not read the store was answered: peers that could read it may have committed")
	}
}

func TestFailedWriteDuringCommitStopsTheReplica(t *testing.T) {
	server, store := newFailingStoreServer()
	snapshot := begin(t, server)
	store.failWrites = true
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSnapshot, ClientID: 7, Sequence: 1,
		Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}}}
	if !applyExpectingStop(t, server, command) {
		t.Fatal("a commit whose write failed was answered and the replica kept applying")
	}
}
