package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kvraft"
)

const (
	toolTimeout  = 5 * time.Minute
	probeTimeout = time.Second
)

const windowsConnectionRefused = syscall.Errno(10061)

type toolSettings struct {
	restoreFrom string
	verify      string
	list        bool
	force       bool
}

func (tool toolSettings) active() bool {
	return tool.restoreFrom != "" || tool.verify != "" || tool.list
}

func runTool(tool toolSettings, archive archiveSettings, controller string) error {
	objects, err := newObjectClient(archive, os.Getenv)
	if err != nil {
		return err
	}
	if objects == nil {
		return errors.New("the backup tools need --s3-bucket")
	}
	ctx, cancel := context.WithTimeout(context.Background(), toolTimeout)
	defer cancel()
	switch {
	case tool.list:
		return listBackups(ctx, objects)
	case tool.verify != "":
		_, err := verifyBackup(ctx, objects, tool.verify)
		return err
	default:
		return restoreFromBackup(ctx, objects, tool.restoreFrom, controller, tool.force)
	}
}

func listBackups(ctx context.Context, objects backup.ObjectStore) error {
	ids, err := backup.List(ctx, objects)
	if err != nil {
		return err
	}
	for _, id := range ids {
		manifest, err := backup.ReadManifest(ctx, objects, id)
		if err != nil {
			fmt.Printf("%s  unreadable: %v\n", id, err)
			continue
		}
		fmt.Printf("%s  %s  %d groups  controller config %d\n", id, manifest.CreatedAt.Format(time.RFC3339), len(manifest.Groups), manifest.Controller.LatestConfig)
	}
	return nil
}

func verifyBackup(ctx context.Context, objects backup.ObjectStore, id string) (backup.Loaded, error) {
	loaded, err := backup.Load(ctx, objects, id, kvraft.InspectSnapshot)
	if err != nil {
		return backup.Loaded{}, err
	}
	if loaded.Manifest.StorageFormat != kvraft.SnapshotFormat {
		return backup.Loaded{}, fmt.Errorf("backup %s: storage format %d, this server reads %d", id, loaded.Manifest.StorageFormat, kvraft.SnapshotFormat)
	}
	floor, err := generationFloor(loaded)
	if err != nil {
		return backup.Loaded{}, fmt.Errorf("backup %s: %w", id, err)
	}
	generation, err := backup.NextGeneration(ctx, objects, floor)
	if err != nil {
		return backup.Loaded{}, err
	}
	for gid, data := range loaded.GroupData {
		if _, err := kvraft.PrepareFullRestore(data, generation); err != nil {
			return backup.Loaded{}, fmt.Errorf("backup %s: group %d: %w", id, gid, err)
		}
	}
	manifest := loaded.Manifest
	fmt.Printf("backup %s: taken %s, writes paused %d ms, controller at config %d\n", id, manifest.CreatedAt.Format(time.RFC3339), manifest.FreezeMillis, manifest.Controller.LatestConfig)
	for _, entry := range manifest.Groups {
		fmt.Printf("  group %d: config %d, Raft index %d, %d bytes, sha256 %s\n", entry.Group, entry.ConfigNum, entry.RaftIndex, entry.Bytes, entry.SHA256[:12])
	}
	fmt.Printf("  every object present and unchanged; every shard held by exactly one group; a restore now would be generation %d\n", generation)
	return loaded, nil
}

func generationFloor(loaded backup.Loaded) (int, error) {
	floor := 1
	for gid, data := range loaded.GroupData {
		groupFloor, err := kvraft.RestoreGenerationFloor(data)
		if err != nil {
			return 0, fmt.Errorf("group %d: %w", gid, err)
		}
		floor = max(floor, groupFloor)
	}
	return floor, nil
}

func backupAddresses(loaded backup.Loaded, controller string) []string {
	var addresses []string
	latest := loaded.History[len(loaded.History)-1]
	for _, gid := range latest.GroupIDs() {
		addresses = append(addresses, latest.Groups[gid]...)
	}
	for _, address := range strings.Split(controller, ",") {
		if address = strings.TrimSpace(address); address != "" {
			addresses = append(addresses, address)
		}
	}
	return addresses
}

func probeAddresses(addresses []string) (answering, unknown []string) {
	client := http.Client{Timeout: probeTimeout}
	for _, address := range addresses {
		response, err := client.Get("http://" + address + "/status")
		if err == nil {
			response.Body.Close()
			answering = append(answering, address)
			continue
		}
		if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, windowsConnectionRefused) {
			unknown = append(unknown, address)
		}
	}
	return answering, unknown
}

func checkNothingRuns(answering, unknown []string, force bool) error {
	if len(answering) > 0 {
		return fmt.Errorf("refusing to restore: %s still answer; stop every pod and delete its disk first (a full restore replaces the whole cluster)", strings.Join(answering, ", "))
	}
	if len(unknown) > 0 && !force {
		return fmt.Errorf("refusing to restore: cannot tell whether %s are running (not reachable from here: no such host or no answer); run this inside the cluster network, or check yourself that every pod is stopped and every disk deleted and pass --force", strings.Join(unknown, ", "))
	}
	if len(unknown) > 0 {
		fmt.Printf("WARNING: --force: not checked whether %s are running\n", strings.Join(unknown, ", "))
	}
	return nil
}

func restoreFromBackup(ctx context.Context, objects backup.ObjectStore, id, controller string, force bool) error {
	loaded, err := verifyBackup(ctx, objects, id)
	if err != nil {
		return err
	}
	answering, unknown := probeAddresses(backupAddresses(loaded, controller))
	if err := checkNothingRuns(answering, unknown, force); err != nil {
		return err
	}
	floor, err := generationFloor(loaded)
	if err != nil {
		return err
	}
	restore, err := backup.StartRestore(ctx, objects, id, floor)
	if err != nil {
		return err
	}
	fmt.Printf("restore %s (generation %d) from backup %s is ready: start the pods with empty disks.\n", restore.ID, restore.Generation, id)
	fmt.Printf("RPO: writes acknowledged after %s are not in this backup and are lost.\n", loaded.Manifest.CreatedAt.Format(time.RFC3339))
	fmt.Printf("Every change-feed consumer will get 410 once and resync; open transactions get snapshot_too_old.\n")
	return nil
}
