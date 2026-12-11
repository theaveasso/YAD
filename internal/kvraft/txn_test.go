package kvraft

import (
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const tagged = "{ward}"

func taggedShard() int {
	return shardctrl.ShardOf([]byte(tagged))
}

func begin(t *testing.T, server *Server) uint64 {
	t.Helper()
	result := server.applyCommand(Command{Operation: OperationBegin, Key: []byte(tagged + "any")})
	if result.err != nil {
		t.Fatal(result.err)
	}
	var started BeginResult
	if err := json.Unmarshal(result.value, &started); err != nil || started.Shard != taggedShard() {
		t.Fatalf("begin = %s, %v", result.value, err)
	}
	return started.Snapshot
}

type txnSpec struct {
	snapshot  uint64
	isolation Isolation
	reads     []string
	ranges    []KeyRange
	writes    map[string]string
	clientID  uint64
	sequence  uint64
}

var testClientIDs atomic.Uint64

func commit(t *testing.T, server *Server, spec txnSpec) CommitOutcome {
	t.Helper()
	if spec.clientID == 0 {
		spec.clientID, spec.sequence = testClientIDs.Add(1)+1000, 1
	}
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: spec.snapshot, Isolation: spec.isolation, ClientID: spec.clientID, Sequence: spec.sequence}
	for _, key := range spec.reads {
		command.Reads = append(command.Reads, []byte(tagged+key))
	}
	command.ReadRanges = spec.ranges
	for key, value := range spec.writes {
		command.Writes = append(command.Writes, TxnWrite{Key: []byte(tagged + key), Value: []byte(value), Delete: value == ""})
	}
	command.Key = routingKey(command)
	result := server.applyCommand(command)
	if result.err != nil {
		t.Fatalf("commit: %v", result.err)
	}
	var outcome CommitOutcome
	if err := json.Unmarshal(result.value, &outcome); err != nil {
		t.Fatalf("commit outcome %s: %v", result.value, err)
	}
	return outcome
}

func readAt(server *Server, key string, snapshot uint64) (string, error) {
	value, err := server.snapshotGet(Command{Operation: OperationSnapshotGet, Key: []byte(tagged + key), Shard: taggedShard(), Snapshot: snapshot})
	return string(value), err
}

func TestFirstCommitterWins(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "0", 0, 0)
	first, second := begin(t, server), begin(t, server)
	if outcome := commit(t, server, txnSpec{snapshot: first, writes: map[string]string{"x": "1"}}); !outcome.Committed || outcome.CommitTs != 2 {
		t.Fatalf("first commit = %+v, want committed at 2", outcome)
	}
	if outcome := commit(t, server, txnSpec{snapshot: second, writes: map[string]string{"x": "2"}}); outcome.Committed || outcome.Reason != AbortWriteConflict {
		t.Fatalf("second commit = %+v, want %s", outcome, AbortWriteConflict)
	}
	if result := server.applyCommand(Command{Operation: OperationGet, Key: []byte(tagged + "x")}); string(result.value) != "1" {
		t.Fatalf("x = %q, want the first committer's 1", result.value)
	}
}

func TestPlainPutAfterTheSnapshotIsAConflictToo(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	put(server, tagged+"x", "plain", 0, 0)
	if outcome := commit(t, server, txnSpec{snapshot: snapshot, writes: map[string]string{"x": "txn"}}); outcome.Committed {
		t.Fatalf("commit over a newer plain put = %+v, want aborted", outcome)
	}
}

func TestDisjointWritesBothCommitUnderSnapshotIsolation(t *testing.T) {
	server := newStandaloneBareServer()
	first, second := begin(t, server), begin(t, server)
	spec := txnSpec{reads: []string{"alice", "bob"}}
	spec.snapshot, spec.writes = first, map[string]string{"alice": "off"}
	if outcome := commit(t, server, spec); !outcome.Committed {
		t.Fatalf("first = %+v", outcome)
	}
	spec.snapshot, spec.writes = second, map[string]string{"bob": "off"}
	if outcome := commit(t, server, spec); !outcome.Committed {
		t.Fatalf("second = %+v, want committed under snapshot isolation (write skew)", outcome)
	}
}

func TestSerializableAbortsWhenAReadWasOverwritten(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"alice", "on", 0, 0)
	first, second := begin(t, server), begin(t, server)
	if outcome := commit(t, server, txnSpec{snapshot: first, isolation: IsolationSerializable, reads: []string{"alice"}, writes: map[string]string{"alice": "off"}}); !outcome.Committed {
		t.Fatalf("first = %+v", outcome)
	}
	if outcome := commit(t, server, txnSpec{snapshot: second, isolation: IsolationSerializable, reads: []string{"alice"}, writes: map[string]string{"bob": "off"}}); outcome.Committed || outcome.Reason != AbortReadConflict {
		t.Fatalf("second = %+v, want %s", outcome, AbortReadConflict)
	}

	third := begin(t, server)
	put(server, tagged+"created-later", "now", 0, 0)
	if outcome := commit(t, server, txnSpec{snapshot: third, isolation: IsolationSerializable, reads: []string{"created-later"}, writes: map[string]string{"carol": "x"}}); outcome.Reason != AbortReadConflict {
		t.Fatalf("read of a key that was missing and then created = %+v, want %s", outcome, AbortReadConflict)
	}
	fourth := begin(t, server)
	if outcome := commit(t, server, txnSpec{snapshot: fourth, isolation: IsolationSerializable, reads: []string{"never-written"}, writes: map[string]string{"carol": "y"}}); !outcome.Committed {
		t.Fatalf("read of a key still missing = %+v, want committed", outcome)
	}
}

func TestSnapshotReadsSeeTheSnapshot(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "old", 0, 0)
	snapshot := begin(t, server)
	put(server, tagged+"x", "new", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "y")})
	if value, err := readAt(server, "x", snapshot); err != nil || value != "old" {
		t.Fatalf("x at the snapshot = %q, %v; want old", value, err)
	}
	if _, err := readAt(server, "missing", snapshot); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("missing key at the snapshot: %v, want not found", err)
	}
}

func TestRetriedCommitReturnsTheOriginalOutcome(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	spec := txnSpec{snapshot: snapshot, writes: map[string]string{"x": "1"}, clientID: 7, sequence: 3}
	first := commit(t, server, spec)
	if again := commit(t, server, spec); again != first || !again.Committed {
		t.Fatalf("retry = %+v, want the original %+v", again, first)
	}
	if versions := storedVersions(t, server, tagged+"x"); len(versions) != 1 {
		t.Fatalf("x has %d versions after a retried commit, want 1", len(versions))
	}

	spec.sequence = 4
	aborted := commit(t, server, spec)
	if aborted.Committed {
		t.Fatalf("stale snapshot commit = %+v, want aborted", aborted)
	}
	if again := commit(t, server, spec); again != aborted {
		t.Fatalf("retried abort = %+v, want %+v", again, aborted)
	}
}

func TestCommitSpanningTwoShardsIsRejected(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	other := keyInShard((taggedShard() + 1) % shardctrl.NumShards)
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}, {Key: other, Value: []byte("2")}}}
	command.Key = routingKey(command)
	if result := server.applyCommand(command); !errors.Is(result.err, ErrCrossShard) {
		t.Fatalf("cross-shard commit: %v, want ErrCrossShard", result.err)
	}
	if clock := server.state.Txn[taggedShard()].Clock; clock != 0 {
		t.Fatalf("clock moved to %d after a rejected commit", clock)
	}
}

func TestSnapshotReadChecks(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "1", 0, 0)
	put(server, tagged+"x", "2", 0, 0)
	wrongShard := keyInShard((taggedShard() + 1) % shardctrl.NumShards)
	if _, err := server.snapshotGet(Command{Operation: OperationSnapshotGet, Key: wrongShard, Shard: taggedShard(), Snapshot: 1}); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("read of another shard's key: %v, want ErrCrossShard", err)
	}
	if _, err := readAt(server, "x", 3); !errors.Is(err, ErrSnapshotAhead) {
		t.Fatalf("read ahead of the clock: %v, want ErrSnapshotAhead", err)
	}
	server.state.Txn[taggedShard()].Watermark = 2
	if _, err := readAt(server, "x", 1); !errors.Is(err, ErrSnapshotTooOld) {
		t.Fatalf("read below the watermark: %v, want ErrSnapshotTooOld", err)
	}
	if value, err := readAt(server, "x", 2); err != nil || value != "2" {
		t.Fatalf("read at the watermark = %q, %v", value, err)
	}
}

func TestCommitChecksItsSnapshot(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"x", "1", 0, 0)
	if outcome := commit(t, server, txnSpec{snapshot: 5, writes: map[string]string{"y": "1"}}); outcome.Reason != AbortInvalidSnapshot {
		t.Fatalf("commit with a snapshot ahead of the clock = %+v, want %s", outcome, AbortInvalidSnapshot)
	}
	server.state.Txn[taggedShard()].Watermark = 1
	if outcome := commit(t, server, txnSpec{snapshot: 0, writes: map[string]string{"y": "1"}}); outcome.Reason != AbortSnapshotTooOld {
		t.Fatalf("commit below the watermark = %+v, want %s", outcome, AbortSnapshotTooOld)
	}
}

func TestTransactionOnAShardNotServedIsNotApplied(t *testing.T) {
	server := newBareServer(2)
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 1)})
	if result := server.applyCommand(Command{Operation: OperationBegin, Key: []byte(tagged + "x")}); !errors.Is(result.err, ErrWrongGroup) {
		t.Fatalf("begin on a shard not served: %v", result.err)
	}
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}}, ClientID: 3, Sequence: 1}
	command.Key = routingKey(command)
	if result := server.applyCommand(command); !errors.Is(result.err, ErrWrongGroup) {
		t.Fatalf("commit on a shard not served: %v", result.err)
	}
	if server.state.LastSequence[taggedShard()] != nil {
		t.Fatal("a commit that was not applied touched the duplicate table")
	}
}

func TestMixedIsolationStillAllowsWriteSkew(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"alice", "on", 0, 0)
	put(server, tagged+"bob", "on", 0, 0)
	alice, bob := begin(t, server), begin(t, server)
	if outcome := commit(t, server, txnSpec{snapshot: alice, isolation: IsolationSerializable, reads: []string{"alice", "bob"}, writes: map[string]string{"alice": "off"}}); !outcome.Committed {
		t.Fatalf("alice (serializable) = %+v", outcome)
	}
	if outcome := commit(t, server, txnSpec{snapshot: bob, isolation: IsolationSnapshot, reads: []string{"alice", "bob"}, writes: map[string]string{"bob": "off"}}); !outcome.Committed {
		t.Fatalf("bob (snapshot isolation) = %+v: only written keys are checked for him, so he commits", outcome)
	}
	for _, doctor := range []string{"alice", "bob"} {
		if value, _ := newestStored(server.store, tagged+doctor); string(value) != "off" {
			t.Fatalf("%s = %q", doctor, value)
		}
	}
}
