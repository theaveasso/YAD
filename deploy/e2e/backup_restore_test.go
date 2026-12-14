//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"io"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

func takeBackup(t *testing.T) backup.Manifest {
	t.Helper()
	token := envFileValue("YAD_INTERNAL_TOKEN")
	if token == "" {
		t.Fatal("YAD_INTERNAL_TOKEN not in the environment or .env")
	}
	request, _ := http.NewRequest(http.MethodPost, "http://"+clientAddress+"/admin/backup?label=e2e", nil)
	request.Header.Set(kvhttp.InternalTokenHeader, token)
	response, err := (&http.Client{Timeout: 3 * time.Minute}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /admin/backup: %d %s", response.StatusCode, body)
	}
	var manifest backup.Manifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		t.Fatal(err)
	}
	return manifest
}

func loseEveryDisk(t *testing.T) {
	t.Helper()
	kubectl(t, "scale", "statefulset", "-l", "app.kubernetes.io/name=yad", "--replicas=0")
	deadline := time.Now().Add(3 * time.Minute)
	for strings.TrimSpace(kubectl(t, "get", "pods", "-l", "app.kubernetes.io/name=yad", "-o", "name")) != "" {
		if time.Now().After(deadline) {
			t.Fatal("YAD pods still running 3 minutes after scaling to 0")
		}
		time.Sleep(2 * time.Second)
	}
	var claims []string
	for _, name := range strings.Fields(kubectl(t, "get", "pvc", "-o", "name")) {
		if strings.HasPrefix(name, "persistentvolumeclaim/data-yad-") {
			claims = append(claims, name)
		}
	}
	kubectl(t, append([]string{"delete", "--wait=true"}, claims...)...)
	t.Logf("every YAD pod stopped and all %d disks (PVCs) deleted; Floci keeps the bucket", len(claims))
}

func TestE2EFullClusterRestoreFromBackup(t *testing.T) {
	waitForRollout(t)
	bucket := snapshotBucketClient(t)
	store := kvclient.NewRemoteStore([]string{clientAddress})
	tag := strconv.FormatInt(time.Now().UnixNano(), 36)

	acknowledged := map[string]string{}
	writeKeys(t, store, "full-restore-"+tag, 300, acknowledged)
	if len(acknowledged) != 300 {
		t.Fatalf("only %d of 300 writes acknowledged", len(acknowledged))
	}
	bank := txnworkload.Bank{Tag: "restore-bank-" + tag, Accounts: 8, StartBalance: 100, MaxTransfer: 20, Transferrers: 3, Auditors: 1, Pause: 5 * time.Millisecond,
		NewSession: func() txnworkload.Session { return e2eSession{kvclient.NewRemoteStore([]string{clientAddress})} }}
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	bankCtx, stopBank := context.WithTimeout(context.Background(), 10*time.Second)
	beforeReport := bank.Run(bankCtx)
	stopBank()
	if err := beforeReport.Check(bank); err != nil {
		t.Fatalf("bank before the backup: %v", err)
	}
	feedTag := "{restore-feed-" + tag + "}"
	feedShard := shardctrl.ShardOf([]byte(feedTag))
	for index := range 20 {
		if err := store.Put([]byte(fmt.Sprintf("%searly-%02d", feedTag, index)), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	configBefore := latestConfig(t)

	backupStarted := time.Now()
	manifest := takeBackup(t)
	backupTook := time.Since(backupStarted)
	totalBytes := 0
	for _, entry := range manifest.Groups {
		totalBytes += entry.Bytes
	}
	t.Logf("backup %s: %d groups, %d bytes, controller at config %d, writes paused %d ms, took %v", manifest.ID, len(manifest.Groups), totalBytes, manifest.Controller.LatestConfig, manifest.FreezeMillis, backupTook.Round(time.Millisecond))

	lostKeys := map[string]string{}
	writeKeys(t, store, "after-backup-"+tag, 50, lostKeys)
	for index := range 5 {
		store.Put([]byte(fmt.Sprintf("%slate-%02d", feedTag, index)), []byte("x"))
	}
	feedBatch, err := store.Changes(feedShard, 0, 1000, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	consumerPosition := feedBatch.Clock

	markerBefore, _, err := backup.ReadCurrent(context.Background(), bucket)
	if err != nil {
		t.Fatal(err)
	}
	if output, err := exec.Command("make", "-C", "../..", "restore", "BACKUP="+manifest.ID).CombinedOutput(); err == nil || !strings.Contains(string(output), "refusing to restore") {
		t.Fatalf("make restore while the cluster runs: %v\n%s", err, output)
	}
	if markerAfter, _, _ := backup.ReadCurrent(context.Background(), bucket); markerAfter != markerBefore {
		t.Fatalf("a refused restore changed the restore marker: %+v -> %+v", markerBefore, markerAfter)
	}
	t.Log("make restore while YAD pods and disks exist: refused, restore marker unchanged")

	disasterStarted := time.Now()
	loseEveryDisk(t)
	restoreStarted := time.Now()
	output, err := exec.Command("make", "-C", "../..", "restore", "BACKUP="+manifest.ID).CombinedOutput()
	if err != nil {
		t.Fatalf("make restore: %v\n%s", err, output)
	}
	restoreTook := time.Since(restoreStarted)
	t.Logf("make restore BACKUP=%s took %v:\n%s", manifest.ID, restoreTook.Round(time.Second), lastLines(string(output), 6))
	current, found, err := backup.ReadCurrent(context.Background(), bucket)
	if err != nil || !found || current.Backup != manifest.ID {
		t.Fatalf("restore marker %+v, %v, %v", current, found, err)
	}

	served := map[int]int{}
	for _, group := range dataGroups(t) {
		leaderPod, _ := waitForGroupLeader(t, group, 1)
		var status kvhttp.Status
		for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(time.Second) {
			if status, err = podStatus(leaderPod); err == nil && status.Leader && len(status.Moving) == 0 && status.ConfigNum >= configBefore.Num {
				break
			}
		}
		if status.Incarnation != current.ID {
			t.Fatalf("%s is in incarnation %q, want %q", leaderPod, status.Incarnation, current.ID)
		}
		for _, shard := range status.Shards {
			if previous, taken := served[shard]; taken {
				t.Fatalf("shard %d served by groups %d and %d", shard, previous, group)
			}
			served[shard] = group
		}
	}
	if len(served) != shardctrl.NumShards {
		t.Fatalf("%d shards served after the restore, want %d: %v", len(served), shardctrl.NumShards, served)
	}
	t.Logf("disaster to every group serving again: %v (restore incarnation %s, generation %d)", time.Since(disasterStarted).Round(time.Second), current.ID, current.Generation)

	restored := kvclient.NewRemoteStore([]string{clientAddress})
	expectAll(t, restored, acknowledged)
	gone := 0
	for key := range lostKeys {
		if _, err := restored.Get([]byte(key)); errors.Is(err, kv.ErrNotFound) {
			gone++
		}
	}
	if gone != len(lostKeys) {
		t.Fatalf("%d of %d writes made after the backup are gone, want all of them", gone, len(lostKeys))
	}
	t.Logf("%d of %d keys written before the backup are back; %d of %d written after it are gone (RPO)", len(acknowledged), len(acknowledged), gone, len(lostKeys))

	if _, err := restored.Changes(feedShard, consumerPosition, 10, 0, ""); !errors.Is(err, kvraft.ErrFeedTrimmed) {
		t.Fatalf("a feed consumer at %d from before the disaster: %v, want 410 (resync)", consumerPosition, err)
	}
	resyncAt, pairs, err := restored.SnapshotShard(feedShard)
	if err != nil {
		t.Fatal(err)
	}
	early, late := 0, 0
	for _, pair := range pairs {
		switch {
		case strings.HasPrefix(pair.Key, feedTag+"early-"):
			early++
		case strings.HasPrefix(pair.Key, feedTag+"late-"):
			late++
		}
	}
	if early != 20 || late != 0 || resyncAt < 1<<40 {
		t.Fatalf("resync snapshot at %d: %d early and %d late keys; want >= 2^40, 20 and 0", resyncAt, early, late)
	}
	t.Logf("feed consumer at %d got 410; resync snapshot at %d has the 20 events from before the backup", consumerPosition, resyncAt)

	bankCtx, stopBank = context.WithTimeout(context.Background(), 10*time.Second)
	afterReport := bank.Run(bankCtx)
	stopBank()
	if err := afterReport.Check(bank); err != nil {
		t.Fatalf("bank after the restore: %v", err)
	}
	t.Logf("bank after the restore: %v", afterReport)

	recorder := linearizability.NewRecorder()
	workloadCtx, stopWorkload := context.WithTimeout(context.Background(), 15*time.Second)
	defer stopWorkload()
	done := make(chan struct{})
	for clientNumber := range 4 {
		go func() {
			defer func() { done <- struct{}{} }()
			linearizability.RunKVWorkload(workloadCtx, clientNumber, kvclient.NewRemoteStore([]string{clientAddress}), linearizability.KVWorkload{Keys: 8, KeyPrefix: "restored-" + tag + "-", Pause: 5 * time.Millisecond}, recorder)
		}()
	}
	for range 4 {
		<-done
	}
	history := recorder.History()
	if result := linearizability.Check(linearizability.KVModel, history, 2*time.Minute); result != linearizability.Ok {
		t.Fatalf("post-restore workload (%d operations): %v", len(history), result)
	}
	t.Logf("post-restore workload: %d operations, linearizable", len(history))
}

func lastLines(text string, count int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) > count {
		lines = lines[len(lines)-count:]
	}
	return strings.Join(lines, "\n")
}
