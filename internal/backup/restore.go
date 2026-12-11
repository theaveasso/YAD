package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/theaveasso/YAD/internal/objectstore"
)

const currentRestoreKey = "restore/current.json"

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

// StartRestore makes backupID the cluster's next incarnation, one generation above the previous.
func StartRestore(ctx context.Context, store ObjectStore, backupID string) (Restore, error) {
	previous, _, err := ReadCurrent(ctx, store)
	if err != nil {
		return Restore{}, err
	}
	restore := Restore{ID: NewID("r"), Backup: backupID, Generation: previous.Generation + 1, CreatedAt: time.Now().UTC()}
	encoded, err := json.MarshalIndent(restore, "", "  ")
	if err != nil {
		return Restore{}, err
	}
	return restore, store.Put(ctx, currentRestoreKey, encoded)
}

func claimKey(restore Restore, member string, nodeID int) string {
	return fmt.Sprintf("%sclaims/%s/node-%d", restore.Prefix(), member, nodeID)
}

// Claim records that nodeID of member (e.g. "group-1", "controller") takes its one fresh start in this restore; false means it already did.
func Claim(ctx context.Context, store ObjectStore, restore Restore, member string, nodeID int) (bool, error) {
	key := claimKey(restore, member, nodeID)
	keys, err := store.List(ctx, key)
	if err != nil {
		return false, err
	}
	if slices.Contains(keys, key) {
		return false, nil
	}
	return true, store.Put(ctx, key, []byte(time.Now().UTC().Format(time.RFC3339)))
}
