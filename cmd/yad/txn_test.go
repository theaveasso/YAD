package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

type fakeTxnStore struct {
	*memstore.Store
	isolations []kvraft.Isolation
}

type fakeTxn struct {
	store  *fakeTxnStore
	writes map[string][]byte
}

func (store *fakeTxnStore) begin(key []byte, isolation kvraft.Isolation) (shellTxn, error) {
	store.isolations = append(store.isolations, isolation)
	return &fakeTxn{store: store, writes: map[string][]byte{}}, nil
}

func (txn *fakeTxn) Get(key []byte) ([]byte, error) {
	if value, found := txn.writes[string(key)]; found {
		return value, nil
	}
	return txn.store.Store.Get(key)
}

func (txn *fakeTxn) Put(key, value []byte) error {
	txn.writes[string(key)] = value
	return nil
}

func (txn *fakeTxn) Delete(key []byte) error {
	return txn.Put(key, nil)
}

func (txn *fakeTxn) ScanPrefix(prefix []byte, limit int) ([]kv.KV, error) {
	keyRange := kvraft.PrefixRange(prefix)
	return txn.store.Store.Scan(keyRange.Start, keyRange.End)
}

func (txn *fakeTxn) Commit() (kvraft.CommitOutcome, error) {
	for key, value := range txn.writes {
		txn.store.Store.Put([]byte(key), value)
	}
	return kvraft.CommitOutcome{Committed: true, CommitTs: 7}, nil
}

func (txn *fakeTxn) Snapshot() kvraft.BeginResult {
	return kvraft.BeginResult{Shard: 3, Snapshot: 6}
}

func TestShellTransaction(t *testing.T) {
	store := &fakeTxnStore{Store: memstore.New()}
	store.Store.Put([]byte("{ward}slot/1"), []byte("taken"))
	store.Store.Put([]byte("{ward}slot/2"), []byte("free"))
	script := "begin {ward}alice serializable\nput {ward}alice off\nget {ward}alice\nget {ward}nobody\nscan {ward}slot/\nscan {ward}none/\nscan\ncommit\nget {ward}alice\nbegin {ward}bob\nput {ward}bob off\nabort\nget {ward}bob\ncommit\nexit\n"
	var output bytes.Buffer
	runShellWith(store, store.begin, strings.NewReader(script), &output)
	text := output.String()
	for _, want := range []string{
		"BEGIN serializable: shard 3, snapshot 6",
		"buffered",
		"off",
		kv.ErrNotFound.Error(),
		"{ward}slot/1 = taken\n{ward}slot/2 = free\n2 keys",
		"0 keys",
		"scan <prefix> [limit]",
		"COMMITTED at 7",
		"ABORTED by you",
		"no transaction is open",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output missing %q\n--- output ---\n%s", want, text)
		}
	}
	if _, err := store.Store.Get([]byte("{ward}bob")); err == nil {
		t.Error("an aborted transaction's write reached the store")
	}
	if len(store.isolations) != 2 || store.isolations[0] != kvraft.IsolationSerializable || store.isolations[1] != kvraft.IsolationSnapshot {
		t.Errorf("isolations %v, want serializable then snapshot", store.isolations)
	}
}

func TestShellWithoutTransactions(t *testing.T) {
	var output bytes.Buffer
	runShell(memstore.New(), strings.NewReader("begin k\nexit\n"), &output)
	if !strings.Contains(output.String(), "transactions need --engine remote") {
		t.Errorf("output: %s", output.String())
	}
}

type skewTxn struct {
	fakeTxn
}

func (txn *skewTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

func TestPhantomDemoPrintsBothLevels(t *testing.T) {
	store := &fakeTxnStore{Store: memstore.New()}
	begin := func(key []byte, serializable bool) (txnworkload.Txn, error) {
		return &skewTxn{fakeTxn: fakeTxn{store: store, writes: map[string][]byte{}}}, nil
	}
	var output bytes.Buffer
	if err := runPhantomDemo(begin, &output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	for _, want := range []string{"== snapshot isolation ==", "== serializable ==", "alice: begin, finds 0 bookings", "PHANTOM"} {
		if !strings.Contains(text, want) {
			t.Errorf("demo output missing %q\n%s", want, text)
		}
	}
}

func TestWriteSkewDemoPrintsBothLevels(t *testing.T) {
	store := &fakeTxnStore{Store: memstore.New()}
	begin := func(key []byte, serializable bool) (txnworkload.Txn, error) {
		return &skewTxn{fakeTxn: fakeTxn{store: store, writes: map[string][]byte{}}}, nil
	}
	var output bytes.Buffer
	if err := runWriteSkewDemo(begin, &output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	for _, want := range []string{"== snapshot isolation ==", "== serializable ==", "alice: begin, sees 2 on call", "WRITE SKEW"} {
		if !strings.Contains(text, want) {
			t.Errorf("demo output missing %q\n%s", want, text)
		}
	}
}
