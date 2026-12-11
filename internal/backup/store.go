package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	manifestVersion = 1
	backupsFolder   = "backups/"
)

// ObjectStore is the part of an S3 client backups need.
type ObjectStore interface {
	Put(ctx context.Context, key string, data []byte) error
	PutIfAbsent(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]string, error)
}

// Inspector reads a captured group snapshot; it refuses a format or protocol this binary can't restore.
type Inspector func(data []byte) (GroupCut, error)

// ObjectInfo names one stored object and how to check it.
type ObjectInfo struct {
	Object string `json:"object"`
	Bytes  int    `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// GroupEntry is one group's captured state machine in a backup.
type GroupEntry struct {
	Group     int `json:"group"`
	RaftIndex int `json:"raftIndex"`
	RaftTerm  int `json:"raftTerm"`
	ConfigNum int `json:"configNum"`
	ObjectInfo
}

// ControllerEntry is the controller's config history in a backup.
type ControllerEntry struct {
	LatestConfig int `json:"latestConfig"`
	ObjectInfo
}

// Manifest lists everything one backup holds; it is written last, so a backup without one does not exist.
type Manifest struct {
	ID            string           `json:"id"`
	Version       int              `json:"version"`
	CreatedAt     time.Time        `json:"createdAt"`
	StorageFormat int              `json:"storageFormat"`
	FreezeMillis  int64            `json:"freezeMillis"`
	Controller    *ControllerEntry `json:"controller"`
	Groups        []GroupEntry     `json:"groups"`
}

// GroupContents is one group's captured snapshot before it is stored.
type GroupContents struct {
	Group     int
	Data      []byte
	RaftIndex int
	RaftTerm  int
	ConfigNum int
}

// Contents is everything a coordinated backup captured.
type Contents struct {
	ID            string
	StorageFormat int
	FreezeMillis  int64
	Controller    []byte
	LatestConfig  int
	Groups        []GroupContents
}

// Loaded is a backup whose every object was read and checked.
type Loaded struct {
	Manifest   Manifest
	History    []shardctrl.Config
	Controller []byte
	GroupData  map[int][]byte
	Cuts       []GroupCut
}

func ManifestKey(id string) string {
	return backupsFolder + id + "/manifest.json"
}

func GroupKey(id string, gid int) string {
	return fmt.Sprintf("%s%s/groups/%d.snap", backupsFolder, id, gid)
}

func ControllerKey(id string) string {
	return backupsFolder + id + "/controller.snap"
}

func describe(key string, data []byte) ObjectInfo {
	sum := sha256.Sum256(data)
	return ObjectInfo{Object: key, Bytes: len(data), SHA256: hex.EncodeToString(sum[:])}
}

func encodeManifest(manifest Manifest) ([]byte, error) {
	return json.MarshalIndent(manifest, "", "  ")
}

// Write stores every object of a backup, then its manifest.
func Write(ctx context.Context, store ObjectStore, contents Contents) (Manifest, error) {
	if len(contents.Controller) == 0 {
		return Manifest{}, errors.New("backup: refusing to write a backup without the controller's config history")
	}
	if len(contents.Groups) == 0 {
		return Manifest{}, errors.New("backup: refusing to write a backup without any group")
	}
	manifest := Manifest{ID: contents.ID, Version: manifestVersion, CreatedAt: time.Now().UTC(), StorageFormat: contents.StorageFormat, FreezeMillis: contents.FreezeMillis}
	for _, group := range contents.Groups {
		key := GroupKey(contents.ID, group.Group)
		if err := store.Put(ctx, key, group.Data); err != nil {
			return Manifest{}, fmt.Errorf("backup: group %d: %w", group.Group, err)
		}
		manifest.Groups = append(manifest.Groups, GroupEntry{Group: group.Group, RaftIndex: group.RaftIndex, RaftTerm: group.RaftTerm, ConfigNum: group.ConfigNum, ObjectInfo: describe(key, group.Data)})
	}
	slices.SortFunc(manifest.Groups, func(left, right GroupEntry) int { return left.Group - right.Group })
	controllerKey := ControllerKey(contents.ID)
	if err := store.Put(ctx, controllerKey, contents.Controller); err != nil {
		return Manifest{}, fmt.Errorf("backup: controller: %w", err)
	}
	manifest.Controller = &ControllerEntry{LatestConfig: contents.LatestConfig, ObjectInfo: describe(controllerKey, contents.Controller)}
	encoded, err := encodeManifest(manifest)
	if err != nil {
		return Manifest{}, err
	}
	if err := store.Put(ctx, ManifestKey(contents.ID), encoded); err != nil {
		return Manifest{}, fmt.Errorf("backup: manifest: %w", err)
	}
	return manifest, nil
}

func readManifest(ctx context.Context, store ObjectStore, id string) (Manifest, error) {
	data, err := store.Get(ctx, ManifestKey(id))
	if errors.Is(err, objectstore.ErrNotFound) {
		return Manifest{}, fmt.Errorf("backup %s: no manifest at %s (no such backup, or it never finished)", id, ManifestKey(id))
	}
	if err != nil {
		return Manifest{}, fmt.Errorf("backup %s: %w", id, err)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("backup %s: manifest: %w", id, err)
	}
	if manifest.Version != manifestVersion {
		return Manifest{}, fmt.Errorf("backup %s: manifest version %d, this server reads %d", id, manifest.Version, manifestVersion)
	}
	if manifest.ID != id {
		return Manifest{}, fmt.Errorf("backup %s: the manifest says it is backup %q", id, manifest.ID)
	}
	return manifest, nil
}

// ReadObject downloads one object of a backup and checks its size and SHA-256.
func ReadObject(ctx context.Context, store ObjectStore, info ObjectInfo, what string) ([]byte, error) {
	data, err := store.Get(ctx, info.Object)
	if errors.Is(err, objectstore.ErrNotFound) {
		return nil, fmt.Errorf("backup: %s: object %s is missing", what, info.Object)
	}
	if err != nil {
		return nil, fmt.Errorf("backup: %s: %w", what, err)
	}
	if got := describe(info.Object, data); got != info {
		return nil, fmt.Errorf("backup: %s: object %s has %d bytes with SHA-256 %s, the manifest says %d bytes with %s", what, info.Object, got.Bytes, got.SHA256, info.Bytes, info.SHA256)
	}
	return data, nil
}

// ReadManifest downloads and checks a backup's manifest only.
func ReadManifest(ctx context.Context, store ObjectStore, id string) (Manifest, error) {
	return readManifest(ctx, store, id)
}

// Load downloads every object of a backup, checks each one, and checks that together they form one consistent cluster.
func Load(ctx context.Context, store ObjectStore, id string, inspect Inspector) (Loaded, error) {
	manifest, err := readManifest(ctx, store, id)
	if err != nil {
		return Loaded{}, err
	}
	if manifest.Controller == nil {
		return Loaded{}, fmt.Errorf("backup %s: the manifest has no controller config history", id)
	}
	loaded := Loaded{Manifest: manifest, GroupData: map[int][]byte{}}
	if loaded.Controller, err = ReadObject(ctx, store, manifest.Controller.ObjectInfo, "controller"); err != nil {
		return Loaded{}, err
	}
	if loaded.History, err = shardctrl.DecodeHistory(loaded.Controller); err != nil {
		return Loaded{}, fmt.Errorf("backup %s: controller: %w", id, err)
	}
	if newest := loaded.History[len(loaded.History)-1].Num; newest != manifest.Controller.LatestConfig {
		return Loaded{}, fmt.Errorf("backup %s: controller history ends at config %d, the manifest says %d", id, newest, manifest.Controller.LatestConfig)
	}
	for _, entry := range manifest.Groups {
		what := fmt.Sprintf("group %d", entry.Group)
		data, err := ReadObject(ctx, store, entry.ObjectInfo, what)
		if err != nil {
			return Loaded{}, err
		}
		cut, err := inspect(data)
		if err != nil {
			return Loaded{}, fmt.Errorf("backup %s: %s: %w", id, what, err)
		}
		cut.Group = entry.Group
		if cut.Config.Num != entry.ConfigNum {
			return Loaded{}, fmt.Errorf("backup %s: %s's snapshot is at config %d, the manifest says %d", id, what, cut.Config.Num, entry.ConfigNum)
		}
		if entry.RaftIndex < 1 || entry.RaftTerm < 1 {
			return Loaded{}, fmt.Errorf("backup %s: %s has Raft index %d term %d, want at least 1", id, what, entry.RaftIndex, entry.RaftTerm)
		}
		loaded.GroupData[entry.Group] = data
		loaded.Cuts = append(loaded.Cuts, cut)
	}
	if err := CheckCut(loaded.History, loaded.Cuts); err != nil {
		return Loaded{}, fmt.Errorf("backup %s: %w", id, err)
	}
	return loaded, nil
}

// List returns the IDs of every finished backup (those with a manifest), oldest name first.
func List(ctx context.Context, store ObjectStore) ([]string, error) {
	keys, err := store.List(ctx, backupsFolder)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, key := range keys {
		if id, found := strings.CutSuffix(strings.TrimPrefix(key, backupsFolder), "/manifest.json"); found && !strings.Contains(id, "/") {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// Group returns a manifest's entry for gid.
func (manifest Manifest) Group(gid int) (GroupEntry, bool) {
	for _, entry := range manifest.Groups {
		if entry.Group == gid {
			return entry, true
		}
	}
	return GroupEntry{}, false
}
