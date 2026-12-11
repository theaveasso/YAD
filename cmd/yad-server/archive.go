package main

import (
	"context"
	"errors"
	"log"

	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

type archiveSettings struct {
	endpoint string
	bucket   string
	region   string
}

func endpointFor(settings archiveSettings) string {
	if settings.endpoint != "" {
		return settings.endpoint
	}
	return "https://s3." + settings.region + ".amazonaws.com"
}

func newArchive(settings archiveSettings, getenv func(string) string) (*snapshotarchive.Archive, error) {
	if settings.bucket == "" {
		return nil, nil
	}
	credentials := objectstore.Credentials{AccessKeyID: getenv("AWS_ACCESS_KEY_ID"), SecretAccessKey: getenv("AWS_SECRET_ACCESS_KEY")}
	if credentials.AccessKeyID == "" || credentials.SecretAccessKey == "" {
		return nil, errors.New("--s3-bucket is set but AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY is empty")
	}
	client := objectstore.New(objectstore.Config{
		Endpoint:    endpointFor(settings),
		Region:      settings.region,
		Bucket:      settings.bucket,
		Credentials: credentials,
	})
	return snapshotarchive.New(client), nil
}

func restoreIfEmpty(ctx context.Context, persister raft.Persister, archive *snapshotarchive.Archive, checkSnapshot func([]byte) error) (restoredIndex int) {
	if existing, err := persister.ReadState(); err != nil || len(existing) > 0 {
		return 0
	}
	snapshot, found, err := archive.Newest(ctx)
	if err != nil {
		log.Printf("restore: cannot read the snapshot archive, starting empty: %v", err)
		return 0
	}
	if !found {
		log.Printf("restore: no snapshot in the archive, starting empty")
		return 0
	}
	if err := checkSnapshot(snapshot.Data); err != nil {
		log.Printf("restore: snapshot %d from node %d is unreadable, starting empty: %v", snapshot.Index, snapshot.NodeID, err)
		return 0
	}
	if err := raft.SeedFromSnapshot(persister, snapshot.Index, snapshot.Term, snapshot.Data); err != nil {
		log.Printf("restore: cannot save snapshot %d, starting empty: %v", snapshot.Index, err)
		return 0
	}
	log.Printf("restore: started from node %d's snapshot at index %d (term %d, %d bytes); waiting for the leader", snapshot.NodeID, snapshot.Index, snapshot.Term, len(snapshot.Data))
	return snapshot.Index
}
