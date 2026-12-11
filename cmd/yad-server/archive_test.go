package main

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/objectstore/s3fake"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

var fakeCredentials = objectstore.Credentials{AccessKeyID: "test-key", SecretAccessKey: "test-secret"}

func fakeEnvironment(name string) string {
	return map[string]string{"AWS_ACCESS_KEY_ID": fakeCredentials.AccessKeyID, "AWS_SECRET_ACCESS_KEY": fakeCredentials.SecretAccessKey}[name]
}

func newFakeArchive(t *testing.T) (*snapshotarchive.Archive, *s3fake.Server) {
	t.Helper()
	fake := s3fake.New(fakeCredentials)
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	archive, err := newArchive(archiveSettings{endpoint: server.URL, bucket: "yad-snapshots", region: "us-east-1"}, groupPrefix(1), fakeEnvironment)
	if err != nil || archive == nil {
		t.Fatalf("newArchive: %v, %v", archive, err)
	}
	return archive, fake
}

func acceptAnySnapshot([]byte) error { return nil }

func TestNewArchiveDisabledWithoutBucket(t *testing.T) {
	archive, err := newArchive(archiveSettings{endpoint: "http://floci:4566"}, groupPrefix(1), fakeEnvironment)
	if archive != nil || err != nil {
		t.Fatalf("newArchive without a bucket = %v, %v; want nil, nil", archive, err)
	}
}

func TestNewArchiveNeedsCredentials(t *testing.T) {
	noCredentials := func(string) string { return "" }
	if _, err := newArchive(archiveSettings{bucket: "yad-snapshots", region: "us-east-1"}, groupPrefix(1), noCredentials); err == nil {
		t.Fatal("newArchive with a bucket but no credentials did not fail")
	}
}

func TestDefaultEndpoint(t *testing.T) {
	if got := endpointFor(archiveSettings{region: "eu-west-1"}); got != "https://s3.eu-west-1.amazonaws.com" {
		t.Fatalf("endpointFor = %q", got)
	}
}

func prepare(t *testing.T, archive *snapshotarchive.Archive, persister raft.Persister, check func([]byte) error) int {
	t.Helper()
	index, err := prepareEmptyDisk(context.Background(), persister, archive, check)
	if err != nil {
		t.Fatalf("prepareEmptyDisk: %v", err)
	}
	return index
}

func refusesVotes(t *testing.T, persister raft.Persister) bool {
	t.Helper()
	node, err := raft.NewNode(raft.DefaultConfig(1, []int{0, 1, 2}), nil, persister, nil)
	if err != nil {
		t.Fatal(err)
	}
	reply := node.HandleRequestVote(raft.RequestVoteArgs{Term: 50, CandidateID: 0, LastLogIndex: 1000, LastLogTerm: 40})
	return !reply.VoteGranted
}

func TestRestoreSeedsFromNewest(t *testing.T) {
	archive, _ := newFakeArchive(t)
	ctx := context.Background()
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("older")})
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 2, Index: 50, Term: 3, Data: []byte("newest")})

	persister := raft.NewMemoryPersister()
	if index := prepare(t, archive, persister, acceptAnySnapshot); index != 50 {
		t.Fatalf("restored index %d, want 50", index)
	}
	if snapshot, _ := persister.ReadSnapshot(); !bytes.Equal(snapshot, []byte("newest")) {
		t.Fatalf("persisted snapshot %q, want newest", snapshot)
	}
	if !refusesVotes(t, persister) {
		t.Fatal("a restored node votes before catching up")
	}
}

func TestRestoreSkipsExistingState(t *testing.T) {
	archive, _ := newFakeArchive(t)
	archive.Upload(context.Background(), snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("s3")})
	persister := raft.NewMemoryPersister()
	persister.Save([]byte("existing"), nil)
	if index := prepare(t, archive, persister, acceptAnySnapshot); index != 0 {
		t.Fatalf("restored over existing state (index %d)", index)
	}
	if state, _ := persister.ReadState(); string(state) != "existing" {
		t.Fatal("existing state was replaced")
	}
}

func TestFreshClusterStartsNormally(t *testing.T) {
	archive, _ := newFakeArchive(t)
	persister := raft.NewMemoryPersister()
	if index := prepare(t, archive, persister, acceptAnySnapshot); index != 0 || persister.StateSize() != 0 {
		t.Fatalf("fresh cluster: index %d, state %d bytes; want 0, 0", index, persister.StateSize())
	}
}

func TestInitialisedClusterWithoutSnapshotStartsWaiting(t *testing.T) {
	archive, _ := newFakeArchive(t)
	archive.MarkInitialised(context.Background())
	persister := raft.NewMemoryPersister()
	if index := prepare(t, archive, persister, acceptAnySnapshot); index != 0 {
		t.Fatalf("restored index %d with no snapshot", index)
	}
	if !refusesVotes(t, persister) {
		t.Fatal("an empty node of an initialised cluster votes before catching up")
	}
}

func TestUnreachableArchiveIsAnError(t *testing.T) {
	archive, fake := newFakeArchive(t)
	archive.Upload(context.Background(), snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("s3")})
	fake.SetFailing(true)
	persister := raft.NewMemoryPersister()
	if _, err := prepareEmptyDisk(context.Background(), persister, archive, acceptAnySnapshot); err == nil {
		t.Fatal("an unreachable archive did not stop startup")
	}
	if persister.StateSize() != 0 {
		t.Fatal("state was written although the archive was unreachable")
	}
}

func TestBrokenNewestFallsBackToOlder(t *testing.T) {
	archive, _ := newFakeArchive(t)
	ctx := context.Background()
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("good")})
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 1, Index: 60, Term: 2, Data: []byte("garbage")})
	rejectGarbage := func(data []byte) error {
		if string(data) == "garbage" {
			return errors.New("broken")
		}
		return nil
	}
	if index := prepare(t, archive, raft.NewMemoryPersister(), rejectGarbage); index != 40 {
		t.Fatalf("restored index %d, want the older good snapshot at 40", index)
	}
}

func TestOnlyBrokenSnapshotsStartWaiting(t *testing.T) {
	archive, _ := newFakeArchive(t)
	ctx := context.Background()
	archive.MarkInitialised(ctx)
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 1, Index: 60, Term: 2, Data: []byte("garbage")})
	rejectAll := func([]byte) error { return errors.New("broken") }
	persister := raft.NewMemoryPersister()
	if index := prepare(t, archive, persister, rejectAll); index != 0 {
		t.Fatalf("restored index %d from a broken snapshot", index)
	}
	if !refusesVotes(t, persister) {
		t.Fatal("a node with only broken snapshots in S3 votes before catching up")
	}
}

func TestMarkInitialisedOnceCommitted(t *testing.T) {
	archive, _ := newFakeArchive(t)
	var applied atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go markInitialisedWhenCommitted(ctx, archive, func() int { return int(applied.Load()) }, 10*time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	if initialised, _ := archive.Initialised(ctx); initialised {
		t.Fatal("marked initialised before anything was committed")
	}
	applied.Store(1)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if initialised, _ := archive.Initialised(ctx); initialised {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("never marked initialised after the first commit")
}

func TestControllerMarkerIsSeparateFromTheGroups(t *testing.T) {
	fake := s3fake.New(fakeCredentials)
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	settings := archiveSettings{endpoint: server.URL, bucket: "yad-snapshots", region: "us-east-1"}
	controllerArchive, _ := newArchive(settings, controllerPrefix, fakeEnvironment)
	groupArchive, _ := newArchive(settings, groupPrefix(1), fakeEnvironment)
	controllerArchive.MarkInitialised(context.Background())

	if initialised, _ := groupArchive.Initialised(context.Background()); initialised {
		t.Fatal("the controller's marker made group 1 look initialised")
	}
	persister := raft.NewMemoryPersister()
	objects, _ := newObjectClient(settings, fakeEnvironment)
	if _, err := prepareStart(context.Background(), objects, t.TempDir(), persister, controllerMember(1)); err != nil {
		t.Fatal(err)
	}
	if !refusesVotes(t, persister) {
		t.Fatal("an empty controller disk of an initialised controller votes before catching up")
	}
}
