package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/theaveasso/YAD/internal/objectstore"
)

const (
	currentRestoreKey = "restore/current.json"
	generationPrefix  = "restore/generations/"
)

func generationKey(generation int) string {
	return fmt.Sprintf("%s%010d.json", generationPrefix, generation)
}

// Restore is one incarnation of the cluster rebuilt from a backup; the zero Restore is the original cluster.
type Restore struct {
	ID         string    `json:"restore"`
	Backup     string    `json:"backup"`
	Generation int       `json:"generation"`
	CreatedAt  time.Time `json:"createdAt"`
}

// Prefix is where this incarnation keeps its snapshots and markers; empty for the original cluster.
func (restore Restore) Prefix() string {
	if restore.ID == "" {
		return ""
	}
	return "restores/" + restore.ID + "/"
}

// ReadCurrent returns the newest restore, if the cluster was ever restored.
func ReadCurrent(ctx context.Context, store ObjectStore) (Restore, bool, error) {
	data, err := store.Get(ctx, currentRestoreKey)
	if errors.Is(err, objectstore.ErrNotFound) {
		return Restore{}, false, nil
	}
	if err != nil {
		return Restore{}, false, err
	}
	var restore Restore
	if err := json.Unmarshal(data, &restore); err != nil {
		return Restore{}, false, fmt.Errorf("backup: %s: %w", currentRestoreKey, err)
	}
	if restore.ID == "" || restore.Backup == "" || restore.Generation < 1 {
		return Restore{}, false, fmt.Errorf("backup: %s is incomplete: %+v", currentRestoreKey, restore)
	}
	owner, err := store.Get(ctx, generationKey(restore.Generation))
	if errors.Is(err, objectstore.ErrNotFound) {
		return restore, true, nil
	}
	if err != nil {
		return Restore{}, false, err
	}
	var taken Restore
	if err := json.Unmarshal(owner, &taken); err != nil || taken.ID != restore.ID {
		return Restore{}, false, fmt.Errorf("backup: %s names restore %s, but generation %d belongs to %q: refusing to use either", currentRestoreKey, restore.ID, restore.Generation, taken.ID)
	}
	return restore, true, nil
}

func randomSuffix() string {
	random := make([]byte, 4)
	rand.Read(random)
	return hex.EncodeToString(random)
}

// NewID returns a backup or restore ID: label, UTC time, random suffix.
func NewID(label string) string {
	return fmt.Sprintf("%s-%s-%s", label, time.Now().UTC().Format("20060102T150405Z"), randomSuffix())
}

// NextGeneration is the generation the next restore takes: above the current restore, above every generation ever taken, and at least floor.
func NextGeneration(ctx context.Context, store ObjectStore, floor int) (int, error) {
	previous, _, err := ReadCurrent(ctx, store)
	if err != nil {
		return 0, err
	}
	keys, err := store.List(ctx, generationPrefix)
	if err != nil {
		return 0, err
	}
	next := max(previous.Generation+1, floor, 1)
	for _, key := range keys {
		var taken int
		if _, err := fmt.Sscanf(strings.TrimPrefix(key, generationPrefix), "%d.json", &taken); err == nil {
			next = max(next, taken+1)
		}
	}
	return next, nil
}

// StartRestore makes backupID the cluster's next incarnation, at least generation floor; of two restores racing for one generation, exactly one succeeds.
func StartRestore(ctx context.Context, store ObjectStore, backupID string, floor int) (Restore, error) {
	generation, err := NextGeneration(ctx, store, floor)
	if err != nil {
		return Restore{}, err
	}
	restore := Restore{ID: NewID("r"), Backup: backupID, Generation: generation, CreatedAt: time.Now().UTC()}
	encoded, err := json.MarshalIndent(restore, "", "  ")
	if err != nil {
		return Restore{}, err
	}
	if err := store.PutIfAbsent(ctx, generationKey(generation), encoded); errors.Is(err, objectstore.ErrExists) {
		return Restore{}, fmt.Errorf("backup: another restore took generation %d first; this one changed nothing (run it again only if that one was a mistake)", generation)
	} else if err != nil {
		return Restore{}, err
	}
	return restore, store.Put(ctx, currentRestoreKey, encoded)
}

func claimKey(restore Restore, member string, nodeID int) string {
	return fmt.Sprintf("%sclaims/%s/node-%d", restore.Prefix(), member, nodeID)
}

// Claim records that nodeID of member (e.g. "group-1", "controller") takes its one fresh start in this restore; false means it already did.
func Claim(ctx context.Context, store ObjectStore, restore Restore, member string, nodeID int) (bool, error) {
	err := store.PutIfAbsent(ctx, claimKey(restore, member, nodeID), []byte(time.Now().UTC().Format(time.RFC3339)))
	if errors.Is(err, objectstore.ErrExists) {
		return false, nil
	}
	return err == nil, err
}
