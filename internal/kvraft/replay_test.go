package kvraft

import (
	"fmt"
	"testing"
)

func TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes(t *testing.T) {
	key := []byte(tagged + "x")
	log := []Command{
		{Operation: OperationPut, Key: key, Value: []byte("1")},
		{Operation: OperationCommit, Shard: taggedShard(), Snapshot: 1, Key: key, Writes: []TxnWrite{{Key: key, Value: []byte("2")}}, ClientID: 4, Sequence: 1},
		{Operation: OperationGet, Key: key},
		rangedCommit(1, 5),
		rangedCommit(2, 6),
		{Operation: OperationDelete, Key: key},
		{Operation: OperationGet, Key: key},
	}
	describe := func(result applyResult) string {
		return fmt.Sprintf("%s|%v", result.value, result.err)
	}
	first := newStandaloneBareServer()
	var firstAnswers []string
	for _, command := range log {
		firstAnswers = append(firstAnswers, describe(first.applyCommand(command)))
	}
	if firstAnswers[1] != `{"committed":true,"commitTs":2}|<nil>` {
		t.Fatalf("the commit in the log should have committed: %s", firstAnswers[1])
	}
	if firstAnswers[3] != `{"committed":false,"reason":"read_range_conflict"}|<nil>` || firstAnswers[4] != `{"committed":true,"commitTs":3}|<nil>` {
		t.Fatalf("ranged commits: %s and %s, want a range conflict and a commit at 3", firstAnswers[3], firstAnswers[4])
	}

	restarted := newStandaloneBareServer()
	restarted.store = first.store
	for index, command := range log {
		if got := describe(restarted.applyCommand(command)); got != firstAnswers[index] {
			t.Fatalf("entry %d (%s) replayed over the store it already wrote: %s, first time %s", index, command.Operation, got, firstAnswers[index])
		}
	}
	if restarted.state.Txn[taggedShard()].Clock != first.state.Txn[taggedShard()].Clock {
		t.Fatalf("clock after replay %d, first time %d", restarted.state.Txn[taggedShard()].Clock, first.state.Txn[taggedShard()].Clock)
	}
}

func rangedCommit(snapshot, clientID uint64) Command {
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSerializable, ClientID: clientID, Sequence: 1,
		ReadRanges: []KeyRange{PrefixRange([]byte(tagged + "x"))}, Writes: []TxnWrite{{Key: []byte(tagged + "y"), Value: []byte("seen no x change")}}}
	command.Key = routingKey(command)
	return command
}

func TestSnapshotsAndTransfersLeaveOutVersionsAboveTheClock(t *testing.T) {
	server := newStandaloneBareServer()
	key := []byte(tagged + "x")
	put(server, string(key), "applied", 0, 0)
	server.store.Put(storageKey(taggedShard(), key, 7), encodeVersion([]byte("from a later log entry"), false))
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	restored := newStandaloneBareServer()
	if restored.state, err = restoreSnapshot(restored.store, data); err != nil {
		t.Fatal(err)
	}
	if versions := storedVersions(t, restored, string(key)); len(versions) != 1 || versions[0] != 1 {
		t.Fatalf("snapshot holds versions %v, want only [1]", versions)
	}
}

func TestMalformedCommitsAreRefusedNotApplied(t *testing.T) {
	server := newStandaloneBareServer()
	key := []byte(tagged + "x")
	for name, command := range map[string]Command{
		"shard out of range": {Operation: OperationCommit, Shard: 99},
		"no writes":          {Operation: OperationCommit, Shard: taggedShard(), Reads: [][]byte{key}},
		"unknown isolation":  {Operation: OperationCommit, Shard: taggedShard(), Isolation: "serialisable", Writes: []TxnWrite{{Key: key, Value: []byte("1")}}},
		"negative shard":     {Operation: OperationCommit, Shard: -1},
		"no client ID":       {Operation: OperationCommit, Shard: taggedShard(), Writes: []TxnWrite{{Key: key, Value: []byte("1")}}},
	} {
		if result := server.applyCommand(command); result.err == nil {
			t.Errorf("%s: applied, want refused", name)
		}
		if _, err := server.Execute(t.Context(), command); err == nil {
			t.Errorf("%s: Execute accepted it", name)
		}
	}
	if server.state.Txn[taggedShard()].Clock != 0 {
		t.Fatal("a refused commit moved the clock")
	}
}
