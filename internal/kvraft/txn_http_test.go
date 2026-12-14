package kvraft

import (
	"errors"
	"github.com/theaveasso/YAD/internal/kvclient"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func remoteStoreFor(cluster *httpCluster, ids ...int) *kvclient.RemoteStore {
	var addresses []string
	for _, id := range ids {
		addresses = append(addresses, strings.TrimPrefix(cluster.urls[id], "http://"))
	}
	return kvclient.NewRemoteStore(addresses)
}

func onCall(t *testing.T, txn *kvclient.RemoteTxn, doctors ...string) int {
	t.Helper()
	count := 0
	for _, doctor := range doctors {
		value, err := txn.Get([]byte("{ward}" + doctor))
		if err != nil {
			t.Fatalf("read %s: %v", doctor, err)
		}
		if string(value) == "on" {
			count++
		}
	}
	return count
}

type writeSkewResult struct {
	first, second CommitOutcome
	onCallAfter   int
}

func runWriteSkew(t *testing.T, store *kvclient.RemoteStore, isolation Isolation) writeSkewResult {
	t.Helper()
	for _, doctor := range []string{"alice", "bob"} {
		if err := store.Put([]byte("{ward}"+doctor), []byte("on")); err != nil {
			t.Fatal(err)
		}
	}
	alice, err := store.Begin([]byte("{ward}alice"), isolation)
	if err != nil {
		t.Fatal(err)
	}
	bob, err := store.Begin([]byte("{ward}bob"), isolation)
	if err != nil {
		t.Fatal(err)
	}
	if onCall(t, alice, "alice", "bob") != 2 || onCall(t, bob, "alice", "bob") != 2 {
		t.Fatal("both doctors must see two on call at their snapshots")
	}
	alice.Put([]byte("{ward}alice"), []byte("off"))
	bob.Put([]byte("{ward}bob"), []byte("off"))
	var result writeSkewResult
	if result.first, err = alice.Commit(); err != nil {
		t.Fatal(err)
	}
	if result.second, err = bob.Commit(); err != nil {
		t.Fatal(err)
	}
	after, err := store.Begin([]byte("{ward}alice"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	result.onCallAfter = onCall(t, after, "alice", "bob")
	return result
}

func TestWriteSkewHappensUnderSnapshotIsolation(t *testing.T) {
	cluster := newHTTPCluster(t)
	result := runWriteSkew(t, remoteStoreFor(cluster, 0, 1, 2), IsolationSnapshot)
	if !result.first.Committed || !result.second.Committed || result.onCallAfter != 0 {
		t.Fatalf("snapshot isolation: %+v; want both committed and nobody on call (write skew)", result)
	}
}

func TestSerializablePreventsWriteSkew(t *testing.T) {
	cluster := newHTTPCluster(t)
	result := runWriteSkew(t, remoteStoreFor(cluster, 0, 1, 2), IsolationSerializable)
	if !result.first.Committed || result.second.Committed || result.second.Reason != AbortReadConflict || result.onCallAfter != 1 {
		t.Fatalf("serializable: %+v; want the second aborted with %s and one doctor on call", result, AbortReadConflict)
	}
}

func TestTransactionThroughAFollower(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.followerID())
	store.Put([]byte("{acct}a"), []byte("100"))
	txn, err := store.Begin([]byte("{acct}a"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if value, err := txn.Get([]byte("{acct}a")); err != nil || string(value) != "100" {
		t.Fatalf("read through a follower = %q, %v", value, err)
	}
	txn.Put([]byte("{acct}a"), []byte("90"))
	if value, _ := txn.Get([]byte("{acct}a")); string(value) != "90" {
		t.Fatalf("a transaction must read its own buffered write, got %q", value)
	}
	txn.Put([]byte("{acct}b"), []byte("10"))
	outcome, err := txn.Commit()
	if err != nil || !outcome.Committed {
		t.Fatalf("commit through a follower = %+v, %v", outcome, err)
	}
	if value, _ := store.Get([]byte("{acct}b")); string(value) != "10" {
		t.Fatalf("b after commit = %q", value)
	}
	other := keyInShard((shardctrl.ShardOf([]byte("{acct}")) + 1) % shardctrl.NumShards)
	if err := txn.Put(other, []byte("x")); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("put to another shard: %v, want ErrCrossShard", err)
	}
	if _, err := txn.Get(other); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("read of another shard: %v, want ErrCrossShard", err)
	}
}

func TestAbortedCommitIsAnAnswerNotARetry(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.followerID())
	first, _ := store.Begin([]byte("{x}k"), IsolationSnapshot)
	second, _ := store.Begin([]byte("{x}k"), IsolationSnapshot)
	first.Put([]byte("{x}k"), []byte("1"))
	second.Put([]byte("{x}k"), []byte("2"))
	if outcome, err := first.Commit(); err != nil || !outcome.Committed {
		t.Fatalf("first = %+v, %v", outcome, err)
	}
	started := time.Now()
	outcome, err := second.Commit()
	if err != nil || outcome.Committed || outcome.Reason != AbortWriteConflict {
		t.Fatalf("second = %+v, %v; want %s", outcome, err, AbortWriteConflict)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("an abort took %v: it was retried instead of answered", elapsed)
	}
}

func TestTxnMetricsCountedOnceAtTheEntryNode(t *testing.T) {
	cluster := newHTTPCluster(t)
	followerID := cluster.followerID()
	store := remoteStoreFor(cluster, followerID)
	first, _ := store.Begin([]byte("{m}k"), IsolationSnapshot)
	second, _ := store.Begin([]byte("{m}k"), IsolationSnapshot)
	first.Put([]byte("{m}k"), []byte("1"))
	second.Put([]byte("{m}k"), []byte("2"))
	first.Commit()
	second.Commit()
	expectMetricLines(t, "follower", metricsOf(t, cluster.handlers[followerID]),
		`yad_txn_commits_total{group="1"} 1`,
		`yad_txn_aborts_total{group="1",reason="write_conflict"} 1`,
	)
	if leaderMetrics := metricsOf(t, cluster.handlers[cluster.leader()]); !strings.Contains(leaderMetrics, `yad_txn_commits_total{group="1"} 0`) {
		t.Errorf("the leader counted the follower's commits:\n%s", leaderMetrics)
	}
}

func TestOldSnapshotsAreVacuumed(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{VersionRetention: 200 * time.Millisecond, VacuumEvery: 100 * time.Millisecond})
	store := remoteStoreFor(cluster, 0, 1, 2)
	store.Put([]byte("{gc}k"), []byte("old"))
	old, err := store.Begin([]byte("{gc}k"), IsolationSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	for number := range 20 {
		store.Put([]byte("{gc}k"), []byte{byte('a' + number)})
	}
	server := cluster.currentServers()[cluster.leader()]
	versionsOf := func() int {
		server.stateMu.RLock()
		defer server.stateMu.RUnlock()
		return len(storedVersions(t, server, "{gc}k"))
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := old.Get([]byte("{gc}k"))
		if errors.Is(err, ErrSnapshotTooOld) && versionsOf() == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 3 s: old snapshot read %v, %d versions of {gc}k; want snapshot too old and 1 version", err, versionsOf())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestCommitWithoutAClientIDIsRefused(t *testing.T) {
	cluster := newHTTPCluster(t)
	body := `{"shard":` + strconv.Itoa(shardctrl.ShardOf([]byte("{c}k"))) + `,"snapshot":0,"writes":[{"key":"{c}k","value":"1"}]}`
	response, err := http.Post(cluster.urls[cluster.leader()]+"/txn/commit", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("commit without X-Client-Id: %d %s, want 400 (a retry could apply it twice)", response.StatusCode, answer)
	}
}
