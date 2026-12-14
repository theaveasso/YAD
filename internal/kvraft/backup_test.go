package kvraft

import (
	"context"
	"errors"
	"github.com/theaveasso/YAD/internal/kvclient"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/raft"
)

func freeze(server *Server, id string, proposedAt time.Time) applyResult {
	return server.applyCommand(Command{Operation: OperationBackupFreeze, BackupID: id, ProposedAt: proposedAt.UnixNano()})
}

func thaw(server *Server, id string) applyResult {
	return server.applyCommand(Command{Operation: OperationBackupThaw, BackupID: id})
}

func TestFreezeRefusesWritesUntilThawed(t *testing.T) {
	server := newStandaloneBareServer()
	if result := freeze(server, "b1", time.Now()); result.err != nil {
		t.Fatal(result.err)
	}
	if result := put(server, "k", "v", 0, 0); !errors.Is(result.err, ErrFrozen) {
		t.Fatalf("put while frozen: %v, want ErrFrozen", result.err)
	}
	result := server.applyCommand(Command{Operation: OperationCommit, Shard: taggedShard(), Key: []byte(tagged + "a"), Isolation: IsolationSnapshot, ClientID: 5, Sequence: 1, Writes: []TxnWrite{{Key: []byte(tagged + "a"), Value: []byte("1")}}})
	if !errors.Is(result.err, ErrFrozen) {
		t.Fatalf("commit while frozen: %s, %v; want ErrFrozen", result.value, result.err)
	}
	if pairs, _ := server.store.Scan(nil, nil); len(pairs) != 0 {
		t.Fatalf("a frozen group stored %d pairs", len(pairs))
	}
	if result := server.applyCommand(Command{Operation: OperationGet, Key: []byte("k")}); errors.Is(result.err, ErrFrozen) {
		t.Fatal("a read through the log was refused while frozen")
	}
	thaw(server, "b1")
	if result := put(server, "k", "v", 0, 0); result.err != nil {
		t.Fatalf("put after the thaw: %v", result.err)
	}
}

func TestFreezeStopsEveryStateChange(t *testing.T) {
	server := newBareServer(2)
	server.state.Protocol = raft.ProtocolLevel
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(1, 1, 2)})
	freeze(server, "b1", time.Now())
	before := server.state.Current.Num
	server.applyCommand(Command{Operation: OperationReconfigure, Config: splitConfig(2, 2, 2)})
	if server.state.Current.Num != before {
		t.Fatalf("a frozen group moved to config %d", server.state.Current.Num)
	}
	for _, operation := range []string{OperationInstallShard, OperationDeleteShard, OperationShardConfirmed, OperationAdvanceWatermark, OperationTrimFeed, OperationHoldSnapshot, OperationRaiseProtocol, OperationBegin} {
		if !refusedWhileFrozen(operation) {
			t.Errorf("%s is applied while frozen", operation)
		}
	}
	for _, operation := range []string{OperationGet, OperationBackupFreeze, OperationBackupThaw} {
		if refusedWhileFrozen(operation) {
			t.Errorf("%s is refused while frozen", operation)
		}
	}
}

func TestFreezeLeavesTheDuplicateTableAlone(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, "k", "1", 7, 1)
	freeze(server, "b1", time.Now())
	put(server, "k", "2", 7, 2)
	shard := CommandShard(Command{Key: []byte("k")})
	if last := server.state.LastSequence[shard][7]; last != 1 {
		t.Fatalf("a refused put moved client 7's last sequence to %d", last)
	}
	thaw(server, "b1")
	if result := put(server, "k", "2", 7, 2); result.err != nil {
		t.Fatal(result.err)
	}
	if value, _ := newestStored(server.store, "k"); string(value) != "2" {
		t.Fatalf("the retried put after the thaw was not applied: %q", value)
	}
}

func TestFreezeNeedsProtocolTwo(t *testing.T) {
	server := newStandaloneBareServer()
	server.state.Protocol = 1
	if result := freeze(server, "b1", time.Now()); !errors.Is(result.err, ErrBackupNotEnabled) {
		t.Fatalf("freeze at protocol 1: %v, want ErrBackupNotEnabled", result.err)
	}
	if result := put(server, "k", "v", 0, 0); result.err != nil {
		t.Fatalf("a refused freeze still froze the group: %v", result.err)
	}
}

func TestFreezeExpiresByTheTimeInTheLog(t *testing.T) {
	server := newStandaloneBareServer()
	start := time.Unix(1000, 0)
	freeze(server, "old", start)
	freeze(server, "new", start.Add(20*time.Second))
	server.applyCommand(Command{Operation: OperationBackupThaw, ProposedAt: start.Add(29 * time.Second).UnixNano()})
	if len(server.state.Freezes) != 2 {
		t.Fatalf("freezes after 29 s: %v, want both", server.state.Freezes)
	}
	server.applyCommand(Command{Operation: OperationBackupThaw, ProposedAt: start.Add(31 * time.Second).UnixNano()})
	if _, held := server.state.Freezes["new"]; !held || len(server.state.Freezes) != 1 {
		t.Fatalf("freezes after 31 s: %v, want only the newer one", server.state.Freezes)
	}
}

func TestCaptureNeedsItsFreezeAndClearsFreezes(t *testing.T) {
	server := newStandaloneBareServer()
	server.node = newIdleNode(t)
	put(server, "k", "v", 0, 0)
	server.appliedIndex = 3
	if _, err := server.CaptureBackup("b1"); err == nil {
		t.Fatal("captured without a freeze")
	}
	freeze(server, "b1", time.Now())
	freeze(server, "test-hold", time.Now())
	captured, err := server.CaptureBackup("b1")
	if err != nil {
		t.Fatal(err)
	}
	if captured.RaftIndex != 3 || captured.RaftTerm < 1 {
		t.Fatalf("captured at index %d term %d, want 3 and at least 1", captured.RaftIndex, captured.RaftTerm)
	}
	decoded, err := decodeStoreSnapshot(captured.Data)
	if err != nil || len(decoded.State.Freezes) != 0 {
		t.Fatalf("captured state has freezes %v (%v)", decoded.State.Freezes, err)
	}
	cut, err := InspectSnapshot(captured.Data)
	if err != nil || cut.Status[0] != backup.StatusServing {
		t.Fatalf("inspect: %+v, %v", cut, err)
	}
}

func TestInspectRefusesANewerProtocol(t *testing.T) {
	server := newStandaloneBareServer()
	server.state.Protocol = raft.ProtocolLevel + 1
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := InspectSnapshot(data); err == nil {
		t.Fatal("a snapshot from a newer protocol was accepted")
	}
}

func TestPrepareFullRestoreMovesEveryOldPositionBelowTheFloor(t *testing.T) {
	server := newStandaloneBareServer()
	commit(t, server, txnSpec{isolation: IsolationSnapshot, writes: map[string]string{"a": "1"}})
	if outcome := commit(t, server, txnSpec{snapshot: begin(t, server), isolation: IsolationSnapshot, writes: map[string]string{"a": "2"}}); !outcome.Committed {
		t.Fatalf("second commit %+v", outcome)
	}
	oldClock := server.state.Txn[taggedShard()].Clock
	data, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}

	restoredOnce := restoredServer(t, data, 1)
	shard := taggedShard()
	base := uint64(1) << 40
	if clock := restoredOnce.state.Txn[shard].Clock; clock != base {
		t.Fatalf("clock after generation 1 = %d, want %d", clock, base)
	}
	if _, err := restoredOnce.changesAfter(shard, oldClock, 10); !errors.Is(err, ErrFeedTrimmed) {
		t.Fatalf("a cursor from the lost timeline: %v, want ErrFeedTrimmed", err)
	}
	if _, err := readAt(restoredOnce, "a", oldClock); !errors.Is(err, ErrSnapshotTooOld) {
		t.Fatalf("a snapshot from the lost timeline: %v, want ErrSnapshotTooOld", err)
	}
	if value, err := readAt(restoredOnce, "a", base); err != nil || value != "2" {
		t.Fatalf("a at the new clock = %q, %v; want 2", value, err)
	}
	commit(t, restoredOnce, txnSpec{snapshot: base, isolation: IsolationSnapshot, writes: map[string]string{"a": "3"}})
	firstTimelineCursor := restoredOnce.state.Txn[shard].Clock
	if firstTimelineCursor != base+1 {
		t.Fatalf("first commit after the restore at %d, want %d", firstTimelineCursor, base+1)
	}

	restoredTwice := restoredServer(t, data, 2)
	if _, err := restoredTwice.changesAfter(shard, firstTimelineCursor, 10); !errors.Is(err, ErrFeedTrimmed) {
		t.Fatalf("a cursor from the first restore's timeline after a second restore: %v, want ErrFeedTrimmed", err)
	}

	server.state.Txn[shard].Clock = base
	tooFar, _ := encodeSnapshot(server.store, server.state)
	if _, err := PrepareFullRestore(tooFar, 1); err == nil {
		t.Fatal("a backup whose clock already reached the generation's base was accepted")
	}
}

func restoredServer(t *testing.T, data []byte, generation int) *Server {
	t.Helper()
	prepared, err := PrepareFullRestore(data, generation)
	if err != nil {
		t.Fatal(err)
	}
	again, err := PrepareFullRestore(data, generation)
	if err != nil {
		t.Fatal(err)
	}
	preparedState, _ := decodeStoreSnapshot(prepared)
	againState, _ := decodeStoreSnapshot(again)
	if !reflect.DeepEqual(preparedState, againState) {
		t.Fatal("PrepareFullRestore is not a pure function of the backup and the generation")
	}
	server := &Server{store: memstore.New(), options: ServerOptions{Group: 1}}
	state, err := restoreSnapshot(server.store, prepared)
	if err != nil {
		t.Fatal(err)
	}
	server.state = state
	return server
}

func newIdleNode(t *testing.T) *raft.Node {
	t.Helper()
	node, err := raft.NewNode(raft.DefaultConfig(0, []int{0}), nil, raft.NewMemoryPersister(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func waitForProtocol(t *testing.T, cluster *httpCluster, level int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for _, server := range cluster.currentServers() {
		for server.currentProtocol() < level && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if server.currentProtocol() < level {
			t.Fatalf("protocol %d after 3 s, want %d", server.currentProtocol(), level)
		}
	}
}

func TestBackupGroupClientFreezesCapturesAndThaws(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{InternalToken: "test-token"})
	waitForProtocol(t, cluster, protocolBackup)
	servers := make([]string, len(cluster.urls))
	for position, address := range cluster.urls {
		servers[position] = strings.TrimPrefix(address, "http://")
	}
	follower := cluster.followerID()
	ordered := append([]string{servers[follower]}, servers...)
	client := httpForTest.newBackupGroupClient("test-token")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := kvclient.NewRemoteStore(servers)
	if err := store.Put([]byte("before"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := client.Freeze(ctx, ordered, "b1"); err != nil {
		t.Fatal(err)
	}
	captured, err := client.Capture(ctx, ordered, "b1")
	if err != nil {
		t.Fatal(err)
	}
	if captured.RaftIndex < 1 || captured.RaftTerm < 1 {
		t.Fatalf("capture at index %d term %d", captured.RaftIndex, captured.RaftTerm)
	}
	restored := restoredServer(t, captured.Data, 1)
	if value, err := newestStored(restored.store, "before"); err != nil || string(value) != "1" {
		t.Fatalf("the capture holds before = %q, %v", value, err)
	}

	putDone := make(chan error, 1)
	started := time.Now()
	go func() { putDone <- store.Put([]byte("during"), []byte("2")) }()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-putDone:
		t.Fatalf("a put finished while the group was frozen: %v", err)
	default:
	}
	if err := client.Thaw(ctx, ordered, "b1"); err != nil {
		t.Fatal(err)
	}
	if err := <-putDone; err != nil {
		t.Fatalf("the put during the freeze failed instead of waiting: %v", err)
	}
	t.Logf("a put that arrived during the freeze finished %v after it started", time.Since(started).Round(time.Millisecond))
	for _, server := range servers {
		refused := false
		for deadline := time.Now().Add(2 * time.Second * slowdown()); !refused && time.Now().Before(deadline); {
			shortCtx, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
			_, err := client.Capture(shortCtx, []string{server}, "b1")
			cancelShort()
			refused = err != nil
		}
		if !refused {
			t.Fatalf("%s still captures under b1 long after the thaw", server)
		}
	}

	wrongToken := httpForTest.newBackupGroupClient("wrong")
	if err := wrongToken.Freeze(ctx, servers, "b2"); err == nil {
		t.Fatal("a freeze with the wrong token was accepted")
	}
}

func TestRestoreGenerationFloorIsAboveEveryClockInTheSnapshot(t *testing.T) {
	server := newStandaloneBareServer()
	commit(t, server, txnSpec{isolation: IsolationSnapshot, writes: map[string]string{"a": "1"}})
	original, err := encodeSnapshot(server.store, server.state)
	if err != nil {
		t.Fatal(err)
	}
	if floor, err := RestoreGenerationFloor(original); err != nil || floor != 1 {
		t.Fatalf("floor of a never-restored snapshot = %d, %v; want 1", floor, err)
	}
	restoredOnce := restoredServer(t, original, 1)
	commit(t, restoredOnce, txnSpec{snapshot: uint64(1) << 40, isolation: IsolationSnapshot, writes: map[string]string{"a": "2"}})
	afterRestore, err := encodeSnapshot(restoredOnce.store, restoredOnce.state)
	if err != nil {
		t.Fatal(err)
	}
	floor, err := RestoreGenerationFloor(afterRestore)
	if err != nil || floor != 2 {
		t.Fatalf("floor of a snapshot taken after the first restore = %d, %v; want 2", floor, err)
	}
	if _, err := PrepareFullRestore(afterRestore, floor); err != nil {
		t.Fatalf("restoring a backup taken after a restore at its floor: %v", err)
	}
}
