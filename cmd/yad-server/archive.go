package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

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

const controllerPrefix = "controller/"

func groupPrefix(group int) string {
	return fmt.Sprintf("groups/%d/", group)
}

func newArchive(settings archiveSettings, prefix string, getenv func(string) string) (*snapshotarchive.Archive, error) {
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
	return snapshotarchive.New(client, prefix), nil
}

func prepareEmptyDisk(ctx context.Context, persister raft.Persister, archive *snapshotarchive.Archive, checkSnapshot func([]byte) error) (restoredIndex int, err error) {
	if existing, err := persister.ReadState(); err != nil || len(existing) > 0 {
		return 0, err
	}
	snapshot, found, err := archive.Newest(ctx, checkSnapshot)
	if err != nil {
		return 0, fmt.Errorf("restore: cannot read the snapshot archive: %w", err)
	}
	if found {
		if err := raft.SeedFromSnapshot(persister, snapshot.Index, snapshot.Term, snapshot.Data); err != nil {
			return 0, err
		}
		log.Printf("restore: started from node %d's snapshot at index %d (term %d, %d bytes); waiting for the leader", snapshot.NodeID, snapshot.Index, snapshot.Term, len(snapshot.Data))
		return snapshot.Index, nil
	}
	initialised, err := archive.Initialised(ctx)
	if err != nil {
		return 0, fmt.Errorf("restore: cannot read the snapshot archive: %w", err)
	}
	if !initialised {
		log.Printf("restore: new cluster (no snapshot, nothing committed yet), starting empty")
		return 0, nil
	}
	log.Printf("restore: the cluster has committed entries but no usable snapshot; starting empty and waiting for the leader")
	return 0, raft.MarkWaitingForLeader(persister)
}

func prepareControllerDisk(ctx context.Context, persister raft.Persister, archive *snapshotarchive.Archive) error {
	_, err := prepareEmptyDisk(ctx, persister, archive, func([]byte) error { return errors.New("the controller keeps no snapshots") })
	return err
}

func markInitialisedWhenCommitted(ctx context.Context, archive *snapshotarchive.Archive, lastApplied func() int, pollInterval time.Duration) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if lastApplied() < 1 {
			continue
		}
		if err := archive.MarkInitialised(ctx); err != nil {
			log.Printf("restore: cannot mark the cluster initialised yet: %v", err)
			continue
		}
		return
	}
}
