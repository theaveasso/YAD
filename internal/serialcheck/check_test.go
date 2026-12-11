package serialcheck

import (
	"strings"
	"testing"
)

func describe(cycle []Edge) string {
	parts := []string{}
	for _, edge := range cycle {
		parts = append(parts, edge.String())
	}
	return strings.Join(parts, ", ")
}

func TestWriteSkewIsACycle(t *testing.T) {
	history := []Txn{
		{ID: "setup", Committed: true, CommitTs: 1, Writes: []string{"alice", "bob"}},
		{ID: "alice", Committed: true, CommitTs: 2, Reads: []Read{{Key: "alice", Saw: "setup"}, {Key: "bob", Saw: "setup"}}, Writes: []string{"alice"}},
		{ID: "bob", Committed: true, CommitTs: 3, Reads: []Read{{Key: "alice", Saw: "setup"}, {Key: "bob", Saw: "setup"}}, Writes: []string{"bob"}},
	}
	cycle, err := Check(history)
	if err != nil || len(cycle) != 2 {
		t.Fatalf("cycle %s, %v; want alice -rw-> bob -rw-> alice", describe(cycle), err)
	}
	for _, edge := range cycle {
		if edge.Kind != AntiDependency {
			t.Fatalf("edge %s, want rw", edge)
		}
	}
}

func TestPhantomIsACycle(t *testing.T) {
	slot := Scan{Start: "slot/", End: "slot0", Saw: map[string]string{}}
	history := []Txn{
		{ID: "alice", Committed: true, CommitTs: 1, Scans: []Scan{slot}, Writes: []string{"slot/alice"}},
		{ID: "bob", Committed: true, CommitTs: 2, Scans: []Scan{slot}, Writes: []string{"slot/bob"}},
	}
	cycle, err := Check(history)
	if err != nil || len(cycle) != 2 || cycle[0].Kind != PredicateAntiDependency {
		t.Fatalf("cycle %s, %v; want two predicate rw edges", describe(cycle), err)
	}
	history[1].Committed = false
	if cycle, err := Check(history); err != nil || cycle != nil {
		t.Fatalf("with bob aborted: %s, %v; want no cycle", describe(cycle), err)
	}
}

func TestReadOnlyAnomalyIsACycle(t *testing.T) {
	history := []Txn{
		{ID: "init", Committed: true, CommitTs: 1, Writes: []string{"batch"}},
		{ID: "receipt", Committed: true, CommitTs: 3, Reads: []Read{{Key: "batch", Saw: "init"}}, Writes: []string{"receipt/1/coffee"}},
		{ID: "close", Committed: true, CommitTs: 2, Reads: []Read{{Key: "batch", Saw: "init"}}, Writes: []string{"batch"}},
		{ID: "report", Committed: true, Reads: []Read{{Key: "batch", Saw: "close"}}, Scans: []Scan{{Start: "receipt/1/", End: "receipt/10", Saw: map[string]string{}}}},
	}
	cycle, err := Check(history)
	if err != nil || len(cycle) != 3 {
		t.Fatalf("cycle %s, %v; want receipt -> close -> report -> receipt", describe(cycle), err)
	}
	history[3].Committed = false
	if cycle, _ := Check(history); cycle != nil {
		t.Fatalf("without the read-only report: %s; want no cycle (SI alone is fine here)", describe(cycle))
	}
}

func TestSerialHistoryHasNoCycle(t *testing.T) {
	history := []Txn{
		{ID: "first", Committed: true, CommitTs: 1, Writes: []string{"x", "slot/a"}},
		{ID: "second", Committed: true, CommitTs: 2, Reads: []Read{{Key: "x", Saw: "first"}}, Scans: []Scan{{Start: "slot/", End: "slot0", Saw: map[string]string{"slot/a": "first"}}}, Writes: []string{"x", "slot/b"}},
		{ID: "reader", Committed: true, Reads: []Read{{Key: "x", Saw: "second"}, {Key: "y", Saw: ""}}, Scans: []Scan{{Start: "slot/", End: "slot0", Saw: map[string]string{"slot/a": "first", "slot/b": "second"}}}},
		{ID: "own", Committed: true, CommitTs: 3, Writes: []string{"x"}, Reads: []Read{{Key: "x", Saw: "own"}}},
	}
	if cycle, err := Check(history); err != nil || cycle != nil {
		t.Fatalf("cycle %s, %v; want none", describe(cycle), err)
	}
}

func TestReadOfAnAbortedWriteIsAnError(t *testing.T) {
	history := []Txn{
		{ID: "aborted", Committed: false, Writes: []string{"x"}},
		{ID: "reader", Committed: true, Reads: []Read{{Key: "x", Saw: "aborted"}}},
	}
	if _, err := Check(history); err == nil {
		t.Fatal("a read of an aborted transaction's write was accepted")
	}
}

func TestAbsentReadsResolveToTheTombstoneAtTheSnapshot(t *testing.T) {
	history := []Txn{
		{ID: "put", Committed: true, CommitTs: 1, Writes: []string{"x"}},
		{ID: "del", Committed: true, CommitTs: 2, Writes: []string{"x"}, Deletes: []string{"x"}},
		{ID: "after", Committed: true, Snapshot: 2, Reads: []Read{{Key: "x", Saw: ""}}},
		{ID: "scanner", Committed: true, Snapshot: 2, Scans: []Scan{{Start: "a", End: "z", Saw: map[string]string{}}}},
	}
	if cycle, err := Check(history); err != nil || cycle != nil {
		t.Fatalf("%s, %v; want no cycle", describe(cycle), err)
	}
	history[2].Snapshot = 1
	if _, err := Check(history); err == nil {
		t.Fatal("a read at snapshot 1 found x absent although put's value was visible: want an error")
	}
	history[2].Snapshot = 2
	history[2].Reads[0].Saw = "del"
	if _, err := Check(history); err == nil {
		t.Fatal("a read saw a value written by a delete: want an error")
	}
}

func TestPhantomThroughADeleteIsACycle(t *testing.T) {
	history := []Txn{
		{ID: "setup", Committed: true, CommitTs: 1, Writes: []string{"slot/a", "slot/b"}},
		{ID: "alice", Committed: true, CommitTs: 2, Snapshot: 1, Scans: []Scan{{Start: "slot/", End: "slot0", Saw: map[string]string{"slot/a": "setup", "slot/b": "setup"}}}, Writes: []string{"slot/a"}, Deletes: []string{"slot/a"}},
		{ID: "bob", Committed: true, CommitTs: 3, Snapshot: 1, Scans: []Scan{{Start: "slot/", End: "slot0", Saw: map[string]string{"slot/a": "setup", "slot/b": "setup"}}}, Writes: []string{"slot/b"}, Deletes: []string{"slot/b"}},
	}
	if cycle, err := Check(history); err != nil || len(cycle) != 2 {
		t.Fatalf("%s, %v; want alice and bob each before the other", describe(cycle), err)
	}
}
