package main

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"testing"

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
	archive, err := newArchive(archiveSettings{endpoint: server.URL, bucket: "yad-snapshots", region: "us-east-1"}, fakeEnvironment)
	if err != nil || archive == nil {
		t.Fatalf("newArchive: %v, %v", archive, err)
	}
	return archive, fake
}

func acceptAnySnapshot([]byte) error { return nil }

func TestNewArchiveDisabledWithoutBucket(t *testing.T) {
	archive, err := newArchive(archiveSettings{endpoint: "http://floci:4566"}, fakeEnvironment)
	if archive != nil || err != nil {
		t.Fatalf("newArchive without a bucket = %v, %v; want nil, nil", archive, err)
	}
}

func TestNewArchiveNeedsCredentials(t *testing.T) {
	noCredentials := func(string) string { return "" }
	if _, err := newArchive(archiveSettings{bucket: "yad-snapshots", region: "us-east-1"}, noCredentials); err == nil {
		t.Fatal("newArchive with a bucket but no credentials did not fail")
	}
}

func TestDefaultEndpoint(t *testing.T) {
	if got := endpointFor(archiveSettings{region: "eu-west-1"}); got != "https://s3.eu-west-1.amazonaws.com" {
		t.Fatalf("endpointFor = %q", got)
	}
}

func TestRestoreSeedsFromNewest(t *testing.T) {
	archive, _ := newFakeArchive(t)
	ctx := context.Background()
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("older")})
	archive.Upload(ctx, snapshotarchive.Snapshot{NodeID: 2, Index: 50, Term: 3, Data: []byte("newest")})

	persister := raft.NewMemoryPersister()
	if index := restoreIfEmpty(ctx, persister, archive, acceptAnySnapshot); index != 50 {
		t.Fatalf("restored index %d, want 50", index)
	}
	if snapshot, _ := persister.ReadSnapshot(); !bytes.Equal(snapshot, []byte("newest")) {
		t.Fatalf("persisted snapshot %q, want newest", snapshot)
	}
	node, err := raft.NewNode(raft.DefaultConfig(1, []int{0, 1, 2}), nil, persister, nil)
	if err != nil {
		t.Fatal(err)
	}
	if commitIndex, _ := node.Progress(); commitIndex != 50 {
		t.Fatalf("seeded node commit index %d, want 50", commitIndex)
	}
}

func TestRestoreSkipsExistingState(t *testing.T) {
	archive, _ := newFakeArchive(t)
	archive.Upload(context.Background(), snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("s3")})
	persister := raft.NewMemoryPersister()
	persister.Save([]byte("existing"), nil)
	if index := restoreIfEmpty(context.Background(), persister, archive, acceptAnySnapshot); index != 0 {
		t.Fatalf("restored over existing state (index %d)", index)
	}
	if state, _ := persister.ReadState(); string(state) != "existing" {
		t.Fatal("existing state was replaced")
	}
}

func TestRestoreFromEmptyBucketStartsEmpty(t *testing.T) {
	archive, _ := newFakeArchive(t)
	persister := raft.NewMemoryPersister()
	if index := restoreIfEmpty(context.Background(), persister, archive, acceptAnySnapshot); index != 0 || persister.StateSize() != 0 {
		t.Fatalf("empty bucket: index %d, state %d bytes; want 0, 0", index, persister.StateSize())
	}
}

func TestRestoreFailureStartsEmpty(t *testing.T) {
	archive, fake := newFakeArchive(t)
	archive.Upload(context.Background(), snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("s3")})
	fake.SetFailing(true)
	persister := raft.NewMemoryPersister()
	if index := restoreIfEmpty(context.Background(), persister, archive, acceptAnySnapshot); index != 0 || persister.StateSize() != 0 {
		t.Fatalf("unreachable store: index %d, state %d bytes; want 0, 0", index, persister.StateSize())
	}
}

func TestRestoreRejectsBrokenSnapshot(t *testing.T) {
	archive, _ := newFakeArchive(t)
	archive.Upload(context.Background(), snapshotarchive.Snapshot{NodeID: 0, Index: 40, Term: 2, Data: []byte("garbage")})
	persister := raft.NewMemoryPersister()
	rejectAll := func([]byte) error { return errors.New("broken") }
	if index := restoreIfEmpty(context.Background(), persister, archive, rejectAll); index != 0 || persister.StateSize() != 0 {
		t.Fatalf("broken snapshot: index %d, state %d bytes; want 0, 0", index, persister.StateSize())
	}
}
