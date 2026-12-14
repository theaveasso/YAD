package kvraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
)

func scannedKeys(pairs []kv.KV) string {
	keys := []string{}
	for _, pair := range pairs {
		keys = append(keys, strings.TrimPrefix(string(pair.Key), "{room}")+"="+string(pair.Value))
	}
	return strings.Join(keys, " ")
}

func TestScanSeesItsOwnWrites(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.followerID())
	for _, key := range []string{"a", "b", "c"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, err := store.Begin([]byte("{room}x"), IsolationSerializable)
	if err != nil {
		t.Fatal(err)
	}
	txn.Put([]byte("{room}slot/b"), []byte("mine"))
	txn.Delete([]byte("{room}slot/c"))
	txn.Put([]byte("{room}slot/d"), []byte("new"))
	txn.Put([]byte("{room}slots"), []byte("outside the prefix"))
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := scannedKeys(pairs); got != "slot/a=stored slot/b=mine slot/d=new" {
		t.Fatalf("scan = %q", got)
	}
	if len(txn.Ranges()) != 1 || string(txn.Ranges()[0].Start) != "{room}slot/" || string(txn.Ranges()[0].End) != "{room}slot0" {
		t.Fatalf("recorded ranges %q, want the whole prefix", txn.Ranges())
	}
	if _, err := txn.ScanPrefix([]byte("slot/"), 0); !errors.Is(err, ErrBadRange) {
		t.Fatalf("untagged scan: %v, want ErrBadRange", err)
	}
	if _, err := txn.ScanPrefix([]byte("{elsewhere}"), 0); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("scan of another shard: %v, want ErrCrossShard", err)
	}
}

func TestTruncatedScanCoversOnlyWhatItReturned(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	for _, key := range []string{"a", "b", "c", "d"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := scannedKeys(pairs); got != "slot/a=stored slot/b=stored" {
		t.Fatalf("scan = %q", got)
	}
	if len(txn.Ranges()) != 1 || string(txn.Ranges()[0].End) != "{room}slot/b\x00" {
		t.Fatalf("recorded ranges %q, want [slot/, slot/b\\x00)", txn.Ranges())
	}
	store.Put([]byte("{room}slot/c"), []byte("changed past the scanned part"))
	txn.Put([]byte("{room}decision"), []byte("x"))
	if outcome, err := txn.Commit(); err != nil || !outcome.Committed {
		t.Fatalf("commit = %+v, %v; a write past the truncated scan is not a conflict", outcome, err)
	}

	own, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	own.Put([]byte("{room}slot/0"), []byte("mine"))
	pairs, _ = own.ScanPrefix([]byte("{room}slot/"), 2)
	if got := scannedKeys(pairs); got != "slot/0=mine slot/a=stored" {
		t.Fatalf("scan with an own write = %q", got)
	}
	if string(own.Ranges()[0].End) != "{room}slot/a\x00" {
		t.Fatalf("covered end %q, want slot/a\\x00", own.Ranges()[0].End)
	}
	store.Put([]byte("{room}slot/a"), []byte("changed inside the scanned part"))
	own.Put([]byte("{room}decision"), []byte("y"))
	if outcome, _ := own.Commit(); outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("commit = %+v, want %s", outcome, AbortReadRangeConflict)
	}
}

func TestScanThroughAFollower(t *testing.T) {
	cluster := newHTTPCluster(t)
	followerID := cluster.followerID()
	store := remoteStoreFor(cluster, followerID)
	store.ReadMode = ReadFollower
	store.Put([]byte("{room}slot/a"), []byte("1"))
	txn, _ := store.Begin([]byte("{room}x"), IsolationSnapshot)
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 0)
	if err != nil || scannedKeys(pairs) != "slot/a=1" {
		t.Fatalf("follower scan = %q, %v", scannedKeys(pairs), err)
	}
	if served := cluster.servers[followerID].reads.count(OperationTxnScan, pathFollower); served != 1 {
		t.Fatalf("the follower served %d scans itself, want 1", served)
	}
}

func TestMinIsolationRefusesSnapshotCommits(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{MinIsolation: IsolationSerializable})
	store := remoteStoreFor(cluster, cluster.followerID())
	if err := store.Put([]byte("{room}plain"), []byte("a blind write is serializable")); err != nil {
		t.Fatalf("plain put: %v", err)
	}
	weak, _ := store.Begin([]byte("{room}x"), IsolationSnapshot)
	weak.Put([]byte("{room}x"), []byte("1"))
	if _, err := weak.Commit(); !errors.Is(err, ErrIsolationTooWeak) {
		t.Fatalf("snapshot commit: %v, want ErrIsolationTooWeak", err)
	}
	strong, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	strong.Put([]byte("{room}x"), []byte("2"))
	if outcome, err := strong.Commit(); err != nil || !outcome.Committed {
		t.Fatalf("serializable commit = %+v, %v", outcome, err)
	}
	if _, err := cluster.servers[cluster.leader()].Execute(t.Context(), Command{Operation: OperationCommit, Shard: 0, Snapshot: 0, ClientID: 3, Sequence: 1,
		Writes: []TxnWrite{{Key: keyInShard(0), Value: []byte("x")}}}); !errors.Is(err, ErrIsolationTooWeak) {
		t.Fatalf("in-process snapshot commit: %v, want ErrIsolationTooWeak", err)
	}
}

func TestRangeCheckMetrics(t *testing.T) {
	cluster := newHTTPCluster(t)
	leaderID := cluster.leader()
	store := remoteStoreFor(cluster, leaderID)
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	txn.ScanPrefix([]byte("{room}slot/"), 0)
	store.Put([]byte("{room}slot/a"), []byte("inserted"))
	store.Put([]byte("{room}other"), []byte("not in the range"))
	txn.Put([]byte("{room}slot/b"), []byte("mine"))
	if outcome, err := txn.Commit(); err != nil || outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("commit = %+v, %v", outcome, err)
	}
	expectMetricLines(t, "leader", metricsOf(t, cluster.handlers[leaderID]),
		`yad_txn_aborts_total{group="1",reason="read_range_conflict"} 1`,
		`yad_txn_range_checks_total{group="1"} 1`,
		`yad_txn_range_events_scanned_total{group="1"} 2`,
		`yad_reads_total{group="1",operation="txn-scan",path="leader"} 1`,
	)
}

func TestScanWithoutALimitReadsEveryPage(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	store.ScanPage = 2
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := scannedKeys(pairs); got != "slot/a=stored slot/b=stored slot/c=stored slot/d=stored slot/e=stored" {
		t.Fatalf("scan without a limit over pages of 2 = %q, want all five", got)
	}
	if len(txn.Ranges()) != 1 || string(txn.Ranges()[0].End) != "{room}slot0" {
		t.Fatalf("recorded ranges %q, want the whole prefix", txn.Ranges())
	}
}

func TestScanFillsItsLimitPastOwnDeletes(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	for _, key := range []string{"a", "b", "c", "d"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	txn.Delete([]byte("{room}slot/a"))
	txn.Delete([]byte("{room}slot/b"))
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if got := scannedKeys(pairs); got != "slot/c=stored slot/d=stored" {
		t.Fatalf("scan with limit 2 after deleting a and b = %q, want c and d", got)
	}
	short, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	short.Delete([]byte("{room}slot/a"))
	pairs, _ = short.ScanPrefix([]byte("{room}slot/"), 3)
	if got := scannedKeys(pairs); got != "slot/b=stored slot/c=stored slot/d=stored" {
		t.Fatalf("scan with limit 3 after deleting a = %q, want b, c and d", got)
	}
}

func TestScanStopsWhenAFullPageEndsAtTheRangeEnd(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	store.ScanPage = 2
	for _, key := range []string{"a", "b", "c"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	pairs, err := txn.Scan(KeyRange{Start: []byte("{room}slot/a"), End: []byte("{room}slot/b\x00")}, 0)
	if err != nil || scannedKeys(pairs) != "slot/a=stored slot/b=stored" {
		t.Fatalf("scan = %q, %v; want a and b", scannedKeys(pairs), err)
	}
}

func TestScanFollowsMoreWhenTheServerPageIsSmaller(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{maxScanPage: 2})
	store := remoteStoreFor(cluster, cluster.leader())
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		store.Put([]byte("{room}slot/"+key), []byte("stored"))
	}
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	pairs, err := txn.ScanPrefix([]byte("{room}slot/"), 0)
	if err != nil || scannedKeys(pairs) != "slot/a=stored slot/b=stored slot/c=stored slot/d=stored slot/e=stored" {
		t.Fatalf("scan through a server with pages of 2 = %q, %v; want all five", scannedKeys(pairs), err)
	}
	limited, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	pairs, _ = limited.ScanPrefix([]byte("{room}slot/"), 3)
	if scannedKeys(pairs) != "slot/a=stored slot/b=stored slot/c=stored" || string(limited.Ranges()[0].End) != "{room}slot/c\x00" {
		t.Fatalf("limit 3 through pages of 2 = %q covering up to %q", scannedKeys(pairs), limited.Ranges()[0].End)
	}
}

func TestOversizedCommitIsA400(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.followerID())
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	started := txn.Snapshot()
	request := wire.CommitRequest{Shard: started.Shard, Snapshot: started.Snapshot, Isolation: IsolationSerializable, Writes: []wire.CommitWrite{{Key: "{room}x", Value: "1"}}}
	for range maxCommitRanges + 1 {
		request.Ranges = append(request.Ranges, PrefixRange([]byte("{room}slot/")))
	}
	body, _ := json.Marshal(request)
	post, _ := http.NewRequest(http.MethodPost, cluster.urls[cluster.followerID()]+"/txn/commit", bytes.NewReader(body))
	post.Header.Set(wire.ClientIDHeader, "77")
	post.Header.Set(wire.SequenceHeader, "1")
	response, err := http.DefaultClient.Do(post)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("commit with %d ranges: status %d, want 400", maxCommitRanges+1, response.StatusCode)
	}
	if _, err := store.Get([]byte("{room}x")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("x after the refused commit: %v, want not found", err)
	}
}
