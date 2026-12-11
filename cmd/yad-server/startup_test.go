package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/objectstore/s3fake"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

func newFakeBucket(t *testing.T) (*objectstore.Client, *s3fake.Server) {
	t.Helper()
	fake := s3fake.New(fakeCredentials)
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client, err := newObjectClient(archiveSettings{endpoint: server.URL, bucket: "yad-snapshots", region: "us-east-1"}, fakeEnvironment)
	if err != nil || client == nil {
		t.Fatalf("newObjectClient: %v, %v", client, err)
	}
	return client, fake
}

type seedCalls struct {
	generations []int
}

func testGroupMember(nodeID int, calls *seedCalls) member {
	return dataMember(1, nodeID, func(data []byte, generation int) ([]byte, error) {
		if calls != nil {
			calls.generations = append(calls.generations, generation)
		}
		if !strings.HasPrefix(string(data), "group-") {
			return nil, errors.New("not a group snapshot")
		}
		return append([]byte("prepared-"), data...), nil
	}, acceptAnySnapshot)
}

func writeFakeBackup(t *testing.T, store backup.ObjectStore) backup.Manifest {
	t.Helper()
	history, err := shardctrl.EncodeHistory([]shardctrl.Config{{Groups: map[int][]string{}}})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := backup.Write(context.Background(), store, backup.Contents{ID: "test-1", StorageFormat: 9, Controller: history, LatestConfig: 0, Groups: []backup.GroupContents{
		{Group: 1, Data: []byte("group-1"), RaftIndex: 42, RaftTerm: 3, ConfigNum: 0},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func startNode(t *testing.T, store backup.ObjectStore, dataDir string, persister raft.Persister, nodeMember member) startup {
	t.Helper()
	started, err := prepareStart(context.Background(), store, dataDir, persister, nodeMember)
	if err != nil {
		t.Fatalf("prepareStart: %v", err)
	}
	return started
}

func TestStartWithoutARestoreUsesTheOriginalPrefix(t *testing.T) {
	store, _ := newFakeBucket(t)
	started := startNode(t, store, t.TempDir(), raft.NewMemoryPersister(), testGroupMember(0, nil))
	if started.prefix != "groups/1/" || started.incarnation != "" || started.restoredIndex != 0 {
		t.Fatalf("started %+v, want the original prefix", started)
	}
}

func TestFirstStartOfARestoreSeedsWithoutWaitingSecondStartWaits(t *testing.T) {
	store, _ := newFakeBucket(t)
	writeFakeBackup(t, store)
	restore, err := backup.StartRestore(context.Background(), store, "test-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	calls := &seedCalls{}
	dataDir := t.TempDir()
	persister := raft.NewMemoryPersister()
	started := startNode(t, store, dataDir, persister, testGroupMember(2, calls))
	if started.restoredIndex != 42 || started.incarnation != restore.ID || started.prefix != restore.Prefix()+"groups/1/" {
		t.Fatalf("started %+v, want index 42 in incarnation %s", started, restore.ID)
	}
	if len(calls.generations) != 1 || calls.generations[0] != 1 {
		t.Fatalf("prepared with generations %v, want [1]", calls.generations)
	}
	snapshot, _ := persister.ReadSnapshot()
	if string(snapshot) != "prepared-group-1" {
		t.Fatalf("seeded snapshot %q", snapshot)
	}
	if waitsForLeader(t, persister) {
		t.Fatal("the first start of a full restore waits for a leader that never comes")
	}
	if onDisk, _ := readDiskIncarnation(dataDir); onDisk != restore.ID {
		t.Fatalf("disk incarnation %q, want %q", onDisk, restore.ID)
	}

	wipedAgain := raft.NewMemoryPersister()
	again := startNode(t, store, t.TempDir(), wipedAgain, testGroupMember(2, calls))
	if again.restoredIndex != 0 || !waitsForLeader(t, wipedAgain) {
		t.Fatalf("a node that lost its disk after its fresh start: %+v, refuses votes %v; want an empty disk that waits", again, waitsForLeader(t, wipedAgain))
	}

	other := raft.NewMemoryPersister()
	startNode(t, store, t.TempDir(), other, testGroupMember(1, nil))
	if waitsForLeader(t, other) {
		t.Fatal("another node's first start waits")
	}
}

func TestDiskOfAnotherIncarnationRefusesToStart(t *testing.T) {
	store, _ := newFakeBucket(t)
	dataDir := t.TempDir()
	persister := raft.NewMemoryPersister()
	raft.MarkWaitingForLeader(persister)
	writeFakeBackup(t, store)
	restore, _ := backup.StartRestore(context.Background(), store, "test-1", 1)
	_, err := prepareStart(context.Background(), store, dataDir, persister, testGroupMember(0, nil))
	if err == nil || !strings.Contains(err.Error(), restore.ID) {
		t.Fatalf("a disk from before the restore: %v, want a refusal naming %s", err, restore.ID)
	}
	if err := writeDiskIncarnation(dataDir, restore.ID); err != nil {
		t.Fatal(err)
	}
	started := startNode(t, store, dataDir, persister, testGroupMember(0, nil))
	if started.prefix != restore.Prefix()+"groups/1/" {
		t.Fatalf("a disk of this incarnation started with prefix %q", started.prefix)
	}
}

func TestUnreachableBucket(t *testing.T) {
	store, fake := newFakeBucket(t)
	dataDir := t.TempDir()
	if err := writeDiskIncarnation(dataDir, "r-earlier"); err != nil {
		t.Fatal(err)
	}
	persister := raft.NewMemoryPersister()
	raft.MarkWaitingForLeader(persister)
	fake.SetFailing(true)
	if started, err := prepareStart(context.Background(), store, dataDir, persister, testGroupMember(0, nil)); err == nil {
		t.Fatalf("a disk with data and the bucket down started (%+v); it may be from before a restore, so it must wait for the bucket", started)
	}
	if _, err := prepareStart(context.Background(), store, t.TempDir(), raft.NewMemoryPersister(), testGroupMember(0, nil)); err == nil {
		t.Fatal("an empty disk started without the bucket")
	}
}

func TestSeedRefusesAChangedObject(t *testing.T) {
	store, fake := newFakeBucket(t)
	writeFakeBackup(t, store)
	backup.StartRestore(context.Background(), store, "test-1", 1)
	if err := store.Put(context.Background(), backup.GroupKey("test-1", 1), []byte("group-X")); err != nil {
		t.Fatal(err)
	}
	_ = fake
	_, err := prepareStart(context.Background(), store, t.TempDir(), raft.NewMemoryPersister(), testGroupMember(0, nil))
	if err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("seed from a changed object: %v, want a SHA-256 refusal", err)
	}
	if err := store.Put(context.Background(), backup.GroupKey("test-1", 1), []byte("group-1")); err != nil {
		t.Fatal(err)
	}
	persister := raft.NewMemoryPersister()
	startNode(t, store, t.TempDir(), persister, testGroupMember(0, nil))
	if waitsForLeader(t, persister) {
		t.Fatal("after a refused seed, the next start waits for a leader: the refused attempt used up the node's fresh start")
	}
}

func TestGroupMissingFromTheBackupStartsNew(t *testing.T) {
	store, _ := newFakeBucket(t)
	writeFakeBackup(t, store)
	restore, _ := backup.StartRestore(context.Background(), store, "test-1", 1)
	persister := raft.NewMemoryPersister()
	started := startNode(t, store, t.TempDir(), persister, dataMember(3, 0, nil, acceptAnySnapshot))
	if started.prefix != restore.Prefix()+"groups/3/" || waitsForLeader(t, persister) {
		t.Fatalf("a group added after the backup: %+v; want a brand-new group in the new incarnation", started)
	}
}

func TestControllerSeedsTheBackedUpHistory(t *testing.T) {
	store, _ := newFakeBucket(t)
	manifest := writeFakeBackup(t, store)
	backup.StartRestore(context.Background(), store, "test-1", 1)
	persister := raft.NewMemoryPersister()
	started := startNode(t, store, t.TempDir(), persister, controllerMember(0))
	snapshot, _ := persister.ReadSnapshot()
	if started.restoredIndex != 1 || len(snapshot) != manifest.Controller.Bytes || waitsForLeader(t, persister) {
		t.Fatalf("controller started %+v with %d bytes; want the history seeded and voting", started, len(snapshot))
	}
}

func waitsForLeader(t *testing.T, persister raft.Persister) bool {
	t.Helper()
	config := raft.DefaultConfig(1, []int{0, 1, 2})
	config.UnsafeSkipVotePromise = true
	node, err := raft.NewNode(config, nil, persister, nil)
	if err != nil {
		t.Fatal(err)
	}
	reply := node.HandleRequestVote(raft.RequestVoteArgs{Term: 1 << 40, CandidateID: 0, LastLogIndex: 1 << 40, LastLogTerm: 1 << 40})
	return !reply.VoteGranted
}

func TestRestoredNodesRefuseAVoteFromAStaleDisk(t *testing.T) {
	store, _ := newFakeBucket(t)
	writeFakeBackup(t, store)
	backup.StartRestore(context.Background(), store, "test-1", 1)
	persister := raft.NewMemoryPersister()
	startNode(t, store, t.TempDir(), persister, testGroupMember(0, nil))
	config := raft.DefaultConfig(1, []int{0, 1, 2})
	config.UnsafeSkipVotePromise = true
	node, err := raft.NewNode(config, nil, persister, nil)
	if err != nil {
		t.Fatal(err)
	}
	staleCandidate := raft.RequestVoteArgs{Term: 500, CandidateID: 2, LastLogIndex: 100000, LastLogTerm: 400}
	if reply := node.HandleRequestVote(staleCandidate); reply.VoteGranted {
		t.Fatalf("a node seeded from the backup (Raft term 3) voted for a disk from before the restore at term 500, log term 400: %+v", reply)
	}
}
