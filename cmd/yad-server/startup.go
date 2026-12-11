package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

const (
	incarnationFile  = "incarnation"
	restoreTermFence = 20
)

type member struct {
	name          string
	nodeID        int
	basePrefix    string
	checkSnapshot func([]byte) error
	seedFrom      func(backup.Manifest) (info backup.ObjectInfo, index, term int, found bool)
	prepareSeed   func(data []byte, generation int) ([]byte, error)
}

type startup struct {
	archive       *snapshotarchive.Archive
	prefix        string
	incarnation   string
	restoredIndex int
}

func dataMember(group, nodeID int, prepareSeed func([]byte, int) ([]byte, error), checkSnapshot func([]byte) error) member {
	return member{
		name:          fmt.Sprintf("group-%d", group),
		nodeID:        nodeID,
		basePrefix:    groupPrefix(group),
		checkSnapshot: checkSnapshot,
		prepareSeed:   prepareSeed,
		seedFrom: func(manifest backup.Manifest) (backup.ObjectInfo, int, int, bool) {
			entry, found := manifest.Group(group)
			return entry.ObjectInfo, entry.RaftIndex, entry.RaftTerm, found
		},
	}
}

func controllerMember(nodeID int) member {
	return member{
		name:          "controller",
		nodeID:        nodeID,
		basePrefix:    controllerPrefix,
		checkSnapshot: func([]byte) error { return errors.New("the controller keeps no snapshots in its archive") },
		prepareSeed: func(data []byte, generation int) ([]byte, error) {
			return data, shardctrl.CheckHistory(data)
		},
		seedFrom: func(manifest backup.Manifest) (backup.ObjectInfo, int, int, bool) {
			if manifest.Controller == nil {
				return backup.ObjectInfo{}, 0, 0, false
			}
			return manifest.Controller.ObjectInfo, 1, 1, true
		},
	}
}

func readDiskIncarnation(dataDir string) (string, error) {
	data, err := os.ReadFile(filepath.Join(dataDir, incarnationFile))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	return strings.TrimSpace(string(data)), err
}

func writeDiskIncarnation(dataDir, restoreID string) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dataDir, incarnationFile), []byte(restoreID+"\n"), 0o644)
}

func incarnationPrefix(restoreID string) string {
	return backup.Restore{ID: restoreID}.Prefix()
}

func (nodeMember member) startWith(store backup.ObjectStore, restoreID string, restoredIndex int) startup {
	prefix := incarnationPrefix(restoreID) + nodeMember.basePrefix
	return startup{archive: snapshotarchive.New(store, prefix), prefix: prefix, incarnation: restoreID, restoredIndex: restoredIndex}
}

func prepareStart(ctx context.Context, store backup.ObjectStore, dataDir string, persister raft.Persister, nodeMember member) (startup, error) {
	existing, err := persister.ReadState()
	if err != nil {
		return startup{}, err
	}
	current, restored, currentErr := backup.ReadCurrent(ctx, store)
	if len(existing) > 0 {
		onDisk, err := readDiskIncarnation(dataDir)
		if err != nil {
			return startup{}, err
		}
		if currentErr != nil {
			return startup{}, fmt.Errorf("cannot read the restore marker, so cannot check that this disk (incarnation %q) is not from before a restore: %w; exiting so the node is restarted once the bucket answers", onDisk, currentErr)
		}
		if onDisk != current.ID {
			return startup{}, fmt.Errorf("this disk belongs to incarnation %q, but the cluster was restored from backup %s as incarnation %q: refusing to start; delete this disk so the node can rejoin the restored cluster", onDisk, current.Backup, current.ID)
		}
		return nodeMember.startWith(store, onDisk, 0), nil
	}
	if currentErr != nil {
		return startup{}, fmt.Errorf("restore: cannot read the restore marker: %w", currentErr)
	}
	started := nodeMember.startWith(store, current.ID, 0)
	if !restored {
		started.restoredIndex, err = prepareEmptyDisk(ctx, persister, started.archive, nodeMember.checkSnapshot)
		return started, err
	}
	if err := writeDiskIncarnation(dataDir, current.ID); err != nil {
		return startup{}, err
	}
	manifest, err := backup.ReadManifest(ctx, store, current.Backup)
	if err != nil {
		return startup{}, fmt.Errorf("restore %s: %w", current.ID, err)
	}
	info, index, term, inBackup := nodeMember.seedFrom(manifest)
	if !inBackup {
		log.Printf("restore %s: %s is not in backup %s; starting it as new in this incarnation", current.ID, nodeMember.name, current.Backup)
		started.restoredIndex, err = prepareEmptyDisk(ctx, persister, started.archive, nodeMember.checkSnapshot)
		return started, err
	}
	data, err := backup.ReadObject(ctx, store, info, nodeMember.name)
	if err != nil {
		return startup{}, fmt.Errorf("restore %s: %w", current.ID, err)
	}
	seed, err := nodeMember.prepareSeed(data, current.Generation)
	if err != nil {
		return startup{}, fmt.Errorf("restore %s: %s: %w", current.ID, nodeMember.name, err)
	}
	fresh, err := backup.Claim(ctx, store, current, nodeMember.name, nodeMember.nodeID)
	if err != nil {
		return startup{}, fmt.Errorf("restore %s: %w", current.ID, err)
	}
	if !fresh {
		log.Printf("restore %s: %s node %d already had its fresh start; this empty disk waits for the leader", current.ID, nodeMember.name, nodeMember.nodeID)
		started.restoredIndex, err = prepareDisk(ctx, persister, started.archive, nodeMember.checkSnapshot, true)
		return started, err
	}
	term += current.Generation << restoreTermFence
	if err := raft.SeedForFullRestore(persister, index, term, seed); err != nil {
		return startup{}, err
	}
	log.Printf("restore %s: %s node %d starts from backup %s (Raft index %d, term %d, %d bytes, generation %d); writes acknowledged after %s are not in it", current.ID, nodeMember.name, nodeMember.nodeID, current.Backup, index, term, len(data), current.Generation, manifest.CreatedAt.Format("2006-01-02 15:04:05 MST"))
	started.restoredIndex = index
	return started, nil
}

func prepareGroupSeed(data []byte, generation int) ([]byte, error) {
	return kvraft.PrepareFullRestore(data, generation)
}
