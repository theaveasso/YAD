package kvraft

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func rangedBooking(snapshot, clientID uint64) Command {
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSerializable, ClientID: clientID, Sequence: 1,
		ReadRanges: []KeyRange{bookings()}, Writes: []TxnWrite{{Key: []byte(tagged + "booking/kim"), Value: []byte("x")}}}
	command.Key = RoutingKey(command)
	return command
}

func TestRangedCommitAbortsAtApplyUntilTheProtocolIsRaised(t *testing.T) {
	server := newStandaloneBareServer()
	server.state.Protocol = 0
	result := server.applyCommand(rangedBooking(0, 21))
	var outcome CommitOutcome
	if result.err != nil || json.Unmarshal(result.value, &outcome) != nil || outcome.Reason != AbortRangesNotEnabled || server.state.Txn[taggedShard()].Clock != 0 {
		t.Fatalf("ranged commit before the protocol is raised = %s, %v; want %s and nothing written", result.value, result.err, AbortRangesNotEnabled)
	}
	if outcome := commit(t, server, txnSpec{isolation: IsolationSerializable, reads: []string{"a"}, writes: map[string]string{"b": "1"}}); !outcome.Committed {
		t.Fatalf("a commit without ranges = %+v, want committed", outcome)
	}
	server.applyCommand(Command{Operation: OperationRaiseProtocol, Protocol: raft.ProtocolLevel})
	result = server.applyCommand(rangedBooking(server.state.Txn[taggedShard()].Clock, 22))
	if json.Unmarshal(result.value, &outcome) != nil || !outcome.Committed {
		t.Fatalf("ranged commit after the raise = %s, %v; want committed", result.value, result.err)
	}
}

func TestRangedCommitIsRefusedBeforeTheLogUntilEveryReplicaHasTheProtocol(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{holdProtocol: true})
	leaderID := cluster.leader()
	leader := cluster.servers[leaderID]
	time.Sleep(300 * time.Millisecond)
	if _, err := leader.Execute(context.Background(), rangedBooking(0, 23)); !errors.Is(err, ErrRangesNotEnabled) {
		t.Fatalf("ranged commit before the raise: %v, want ErrRangesNotEnabled", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	value, err := leader.Submit(ctx, rangedBooking(0, 24))
	if err != nil || !json.Valid(value) {
		t.Fatalf("submit: %s, %v", value, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for _, server := range cluster.servers {
		for server.appliedClock(taggedShard()) == 0 && len(server.outcomeOf(taggedShard(), 24).Reason) == 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if outcome := server.outcomeOf(taggedShard(), 24); outcome.Reason != AbortRangesNotEnabled || server.appliedClock(taggedShard()) != 0 {
			t.Fatalf("a replica applied the ranged commit as %+v, clock %d; want %s everywhere", outcome, server.appliedClock(taggedShard()), AbortRangesNotEnabled)
		}
	}
}

func TestProtocolIsRaisedOnceEveryPeerSpeaksIt(t *testing.T) {
	cluster := newHTTPCluster(t)
	deadline := time.Now().Add(3 * time.Second)
	for _, server := range cluster.servers {
		for server.protocol() < raft.ProtocolLevel && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if server.protocol() != raft.ProtocolLevel {
			t.Fatalf("a replica is at protocol %d after 3 s, want %d", server.protocol(), raft.ProtocolLevel)
		}
	}
	recorder := httptest.NewRecorder()
	cluster.handlers[0].ServeHTTP(recorder, httptest.NewRequest("GET", "/status", nil))
	var status wire.Status
	if err := json.Unmarshal(recorder.Body.Bytes(), &status); err != nil || status.Protocol != raft.ProtocolLevel {
		t.Fatalf("/status = %s, want protocol %d", recorder.Body.String(), raft.ProtocolLevel)
	}
}

func (server *Server) appliedClock(shard int) uint64 {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Txn[shard].Clock
}

func (server *Server) outcomeOf(shard int, clientID uint64) CommitOutcome {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Txn[shard].Outcomes[clientID]
}

func (server *Server) protocol() int {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Protocol
}

func fakeTxnServer(t *testing.T, withRangedRoute bool, commitPaths *[]string) *kvclient.RemoteStore {
	shard := shardctrl.ShardOf([]byte("{room}"))
	mux := http.NewServeMux()
	mux.HandleFunc("POST /txn/begin", func(response http.ResponseWriter, request *http.Request) {
		json.NewEncoder(response).Encode(BeginResult{Shard: shard, Snapshot: 1})
	})
	mux.HandleFunc("GET /txn/scan", func(response http.ResponseWriter, request *http.Request) {
		json.NewEncoder(response).Encode(SnapshotPage{Shard: shard, At: 1, Pairs: []SnapshotPair{}})
	})
	committed := func(response http.ResponseWriter, request *http.Request) {
		*commitPaths = append(*commitPaths, request.URL.Path)
		json.NewEncoder(response).Encode(CommitOutcome{Committed: true, CommitTs: 2})
	}
	mux.HandleFunc("POST /txn/commit", committed)
	if withRangedRoute {
		mux.HandleFunc("POST /txn/commit-ranged", committed)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	store := kvclient.NewRemoteStore([]string{strings.TrimPrefix(server.URL, "http://")})
	store.RetryFor = 300 * time.Millisecond
	return store
}

func TestRangedCommitsUseTheirOwnRoute(t *testing.T) {
	var paths []string
	store := fakeTxnServer(t, true, &paths)
	ranged, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	ranged.ScanPrefix([]byte("{room}slot/"), 0)
	ranged.Put([]byte("{room}slot/a"), []byte("1"))
	ranged.Commit()
	plain, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	plain.Put([]byte("{room}y"), []byte("1"))
	plain.Commit()
	snapshotScan, _ := store.Begin([]byte("{room}x"), IsolationSnapshot)
	snapshotScan.ScanPrefix([]byte("{room}slot/"), 0)
	snapshotScan.Put([]byte("{room}z"), []byte("1"))
	snapshotScan.Commit()
	if strings.Join(paths, " ") != "/txn/commit-ranged /txn/commit /txn/commit" {
		t.Fatalf("commit paths %v; want the ranged one on /txn/commit-ranged only", paths)
	}
}

func TestAnOlderServerCannotDropTheRanges(t *testing.T) {
	var paths []string
	store := fakeTxnServer(t, false, &paths)
	txn, _ := store.Begin([]byte("{room}x"), IsolationSerializable)
	txn.ScanPrefix([]byte("{room}slot/"), 0)
	txn.Put([]byte("{room}slot/a"), []byte("1"))
	if _, err := txn.Commit(); !errors.Is(err, ErrRangesNotSupported) {
		t.Fatalf("ranged commit to a server without the route: %v, want ErrRangesNotSupported", err)
	}
	if len(paths) != 0 {
		t.Fatalf("the older server committed %v", paths)
	}
}
