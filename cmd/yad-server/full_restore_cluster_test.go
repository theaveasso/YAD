package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/linearizability"
	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/objectstore/s3fake"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

const restoreTestToken = "test-internal-token"

type restoreCluster struct {
	t           *testing.T
	binary      string
	s3Arguments []string
	environment []string
	controllers []*clusterProcess
	groups      map[int][]*clusterProcess
	objects     *objectstore.Client
}

func (cluster *restoreCluster) startRole(extraArguments []string) []*clusterProcess {
	addresses := freeAddresses(cluster.t, 6)
	raftAddresses, httpAddresses := addresses[:3], addresses[3:]
	var processes []*clusterProcess
	for id := range 3 {
		process := &clusterProcess{binary: cluster.binary, httpAddr: httpAddresses[id], environment: cluster.environment}
		process.arguments = append([]string{
			"--id", fmt.Sprint(id),
			"--peers", joinAddresses(raftAddresses),
			"--peer-http", joinAddresses(httpAddresses),
			"--max-raft-state", "4096",
		}, append(slices.Clone(cluster.s3Arguments), extraArguments...)...)
		process.setDataDir(cluster.t.TempDir())
		process.start(cluster.t)
		processes = append(processes, process)
	}
	cluster.t.Cleanup(func() {
		for _, process := range processes {
			process.kill()
		}
	})
	return processes
}

func (process *clusterProcess) setDataDir(dataDir string) {
	process.dataDir = dataDir
	for position, argument := range process.arguments {
		if argument == "--dir" {
			process.arguments[position+1] = dataDir
			return
		}
	}
	process.arguments = append(process.arguments, "--dir", dataDir)
}

func (cluster *restoreCluster) every() []*clusterProcess {
	all := slices.Clone(cluster.controllers)
	for _, gid := range []int{1, 2} {
		all = append(all, cluster.groups[gid]...)
	}
	return all
}

func (cluster *restoreCluster) destroyEveryDisk() {
	for _, process := range cluster.every() {
		process.kill()
		os.RemoveAll(process.dataDir)
		process.setDataDir(cluster.t.TempDir())
	}
}

func (cluster *restoreCluster) startEvery() {
	for _, process := range cluster.every() {
		process.start(cluster.t)
	}
}

func (cluster *restoreCluster) controllerFlag() string {
	return strings.Join(httpAddressesOf(cluster.controllers), ",")
}

func (cluster *restoreCluster) tool(arguments ...string) (string, error) {
	command := exec.Command(cluster.binary, append(slices.Clone(cluster.s3Arguments), arguments...)...)
	command.Env = append(os.Environ(), cluster.environment...)
	output, err := command.CombinedOutput()
	return string(output), err
}

func (cluster *restoreCluster) groupLeader(gid int, timeout time.Duration) (kvhttp.Status, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, process := range cluster.groups[gid] {
			if nodeStatus, err := status(process.httpAddr); err == nil && nodeStatus.Leader {
				return nodeStatus, true
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return kvhttp.Status{}, false
}

func (cluster *restoreCluster) waitForStatus(gid int, what string, condition func(kvhttp.Status) bool) kvhttp.Status {
	cluster.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if leaderStatus, found := cluster.groupLeader(gid, time.Second); found && condition(leaderStatus) {
			return leaderStatus
		}
		time.Sleep(100 * time.Millisecond)
	}
	cluster.t.Fatalf("group %d: %s never happened within 20 s", gid, what)
	return kvhttp.Status{}
}

func (cluster *restoreCluster) postBackup(address string) backup.Manifest {
	cluster.t.Helper()
	request, _ := http.NewRequest(http.MethodPost, "http://"+address+"/admin/backup?label=test", nil)
	request.Header.Set(kvhttp.InternalTokenHeader, restoreTestToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		cluster.t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK {
		cluster.t.Fatalf("POST /admin/backup: %d %s", response.StatusCode, body)
	}
	var manifest backup.Manifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		cluster.t.Fatal(err)
	}
	return manifest
}

func dataAddresses(cluster *restoreCluster) []string {
	return append(httpAddressesOf(cluster.groups[1]), httpAddressesOf(cluster.groups[2])...)
}

type restoreSession struct{ store *kvclient.RemoteStore }

func (session restoreSession) Begin(key []byte) (txnworkload.Txn, error) {
	txn, err := session.store.Begin(key, kvraft.IsolationSnapshot)
	if err != nil {
		return nil, err
	}
	return restoreTxn{txn}, nil
}

func (session restoreSession) Close() error { return session.store.Close() }

type restoreTxn struct{ *kvclient.RemoteTxn }

func (txn restoreTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

func copyDir(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, _ := filepath.Rel(from, path)
		target := filepath.Join(to, relative)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFullClusterRestoreFromS3(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 9 server processes several times")
	}
	fake := s3fake.New(fakeCredentials)
	fakeServer := httptest.NewServer(fake)
	defer fakeServer.Close()
	cluster := &restoreCluster{
		t:           t,
		binary:      buildServer(t),
		s3Arguments: []string{"--s3-endpoint", fakeServer.URL, "--s3-bucket", "yad-snapshots", "--s3-region", "us-east-1"},
		environment: []string{"AWS_ACCESS_KEY_ID=" + fakeCredentials.AccessKeyID, "AWS_SECRET_ACCESS_KEY=" + fakeCredentials.SecretAccessKey, "YAD_INTERNAL_TOKEN=" + restoreTestToken},
		groups:      map[int][]*clusterProcess{},
	}
	cluster.objects, _ = newObjectClient(archiveSettings{endpoint: fakeServer.URL, bucket: "yad-snapshots", region: "us-east-1"}, fakeEnvironment)
	ctx := context.Background()

	cluster.controllers = cluster.startRole([]string{"--role", "controller"})
	controllerArgument := "--controller=" + cluster.controllerFlag()
	cluster.groups[1] = cluster.startRole([]string{"--group", "1", controllerArgument})
	cluster.waitForStatus(1, "12 shards", func(nodeStatus kvhttp.Status) bool { return len(nodeStatus.Shards) == 12 })
	cluster.groups[2] = cluster.startRole([]string{"--group", "2", controllerArgument})
	cluster.waitForStatus(2, "6 shards", func(nodeStatus kvhttp.Status) bool { return len(nodeStatus.Shards) == 6 })
	cluster.waitForStatus(1, "6 shards", func(nodeStatus kvhttp.Status) bool { return len(nodeStatus.Shards) == 6 })
	cluster.waitForStatus(2, "protocol 2", func(nodeStatus kvhttp.Status) bool { return nodeStatus.Protocol >= 2 })
	cluster.waitForStatus(1, "protocol 2", func(nodeStatus kvhttp.Status) bool { return nodeStatus.Protocol >= 2 })

	client := kvclient.NewRemoteStore(dataAddresses(cluster))
	putNumbered(t, client, "before", 200)

	bank := txnworkload.Bank{Tag: "bank", Accounts: 6, StartBalance: 100, MaxTransfer: 20, Transferrers: 2, Auditors: 1, Pause: 5 * time.Millisecond,
		NewSession: func() txnworkload.Session { return restoreSession{kvclient.NewRemoteStore(dataAddresses(cluster))} }}
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	bankCtx, stopBank := context.WithTimeout(ctx, 2*time.Second)
	beforeReport := bank.Run(bankCtx)
	stopBank()
	if err := beforeReport.Check(bank); err != nil {
		t.Fatalf("bank before the backup: %v", err)
	}

	feedShard := shardctrl.ShardOf([]byte("{feed}"))
	for number := range 15 {
		if err := client.Put([]byte(fmt.Sprintf("{feed}early-%02d", number)), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}

	controller := shardctrl.NewClient(httpAddressesOf(cluster.controllers))
	settled, err := controller.Latest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	movingShard := shardctrl.ShardOf([]byte("{mid}"))
	owner := settled.Shards[movingShard]
	receiver := 3 - owner
	for number := range 10 {
		if err := client.Put([]byte(fmt.Sprintf("{mid}key-%02d", number)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatal(err)
		}
	}
	groupClient := kvhttp.NewBackupGroupClient(restoreTestToken)
	holdCtx, cancelHold := context.WithTimeout(ctx, 5*time.Second)
	defer cancelHold()
	if err := groupClient.Freeze(holdCtx, httpAddressesOf(cluster.groups[receiver]), "test-hold"); err != nil {
		t.Fatal(err)
	}
	if err := controller.Move(ctx, movingShard, receiver); err != nil {
		t.Fatal(err)
	}
	cluster.waitForStatus(owner, "shard in handoff", func(nodeStatus kvhttp.Status) bool { return nodeStatus.Moving[movingShard] == "handoff" })

	if output, err := cluster.tool("--restore-from-s3", "nothing-yet"); err == nil {
		t.Fatalf("a restore from a backup that doesn't exist succeeded:\n%s", output)
	}
	manifest := cluster.postBackup(cluster.groups[owner][0].httpAddr)
	t.Logf("backup %s: writes paused %d ms; groups %+v; controller at config %d", manifest.ID, manifest.FreezeMillis, manifest.Groups, manifest.Controller.LatestConfig)
	ownerEntry, _ := manifest.Group(owner)
	receiverEntry, _ := manifest.Group(receiver)
	if ownerEntry.ConfigNum != settled.Num+1 || receiverEntry.ConfigNum != settled.Num {
		t.Fatalf("backup has group %d at config %d and group %d at %d; want the move caught halfway (%d and %d)", owner, ownerEntry.ConfigNum, receiver, receiverEntry.ConfigNum, settled.Num+1, settled.Num)
	}
	if err := groupClient.Thaw(holdCtx, httpAddressesOf(cluster.groups[receiver]), "test-hold"); err != nil {
		t.Fatal(err)
	}

	putNumbered(t, client, "after", 30)
	for number := range 5 {
		if err := client.Put([]byte(fmt.Sprintf("{feed}late-%02d", number)), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	feedBatch, err := client.Changes(feedShard, 0, 1000, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	consumerPosition := feedBatch.Clock

	if output, err := cluster.tool("--restore-from-s3", manifest.ID, "--controller", cluster.controllerFlag()); err == nil || !strings.Contains(output, "still answer") {
		t.Fatalf("a restore while the cluster runs: %v\n%s", err, output)
	}
	staleDisk := t.TempDir()
	cluster.groups[receiver][2].kill()
	copyDir(t, cluster.groups[receiver][2].dataDir, staleDisk)

	cluster.destroyEveryDisk()
	cluster.startEvery()
	for _, gid := range []int{1, 2} {
		if leaderStatus, found := cluster.groupLeader(gid, 3*time.Second); found {
			t.Fatalf("without a restore, group %d elected a leader on empty disks: %+v", gid, leaderStatus)
		}
	}
	t.Log("every disk lost: without a restore, every node waits for a leader that never comes (the M5 rule)")
	cluster.destroyEveryDisk()

	brokenManifests(t, cluster, manifest)

	output, err := cluster.tool("--restore-from-s3", manifest.ID, "--controller", cluster.controllerFlag())
	if err != nil {
		t.Fatalf("restore: %v\n%s", err, output)
	}
	t.Logf("restore tool:\n%s", output)
	current, found, err := backup.ReadCurrent(ctx, cluster.objects)
	if err != nil || !found || current.Backup != manifest.ID {
		t.Fatalf("restore marker %+v, %v, %v", current, found, err)
	}
	restoredAt := time.Now()
	cluster.startEvery()
	cluster.waitForStatus(receiver, "the half-done move finishes after the restore", func(nodeStatus kvhttp.Status) bool {
		return slices.Contains(nodeStatus.Shards, movingShard) && len(nodeStatus.Moving) == 0
	})
	t.Logf("restored: leaders elected and the half-done move finished %v after the pods started", time.Since(restoredAt).Round(time.Millisecond))

	served := map[int]int{}
	for _, gid := range []int{1, 2} {
		leaderStatus := cluster.waitForStatus(gid, "settled", func(nodeStatus kvhttp.Status) bool { return len(nodeStatus.Moving) == 0 })
		if leaderStatus.Incarnation != current.ID {
			t.Fatalf("group %d's leader is in incarnation %q, want %q", gid, leaderStatus.Incarnation, current.ID)
		}
		for _, shard := range leaderStatus.Shards {
			if previous, taken := served[shard]; taken {
				t.Fatalf("shard %d served by groups %d and %d", shard, previous, gid)
			}
			served[shard] = gid
		}
	}
	if len(served) != shardctrl.NumShards {
		t.Fatalf("after the restore %d shards are served, want %d: %v", len(served), shardctrl.NumShards, served)
	}

	restoredClient := kvclient.NewRemoteStore(dataAddresses(cluster))
	expectNumbered(t, restoredClient, "before", 200)
	lost := 0
	for number := range 30 {
		if _, err := restoredClient.Get([]byte(fmt.Sprintf("after-%03d", number))); errors.Is(err, kv.ErrNotFound) {
			lost++
		}
	}
	if lost != 30 {
		t.Fatalf("%d of 30 writes after the backup are gone, want all 30 (they are past the backup)", lost)
	}
	for number := range 10 {
		value, err := restoredClient.Get([]byte(fmt.Sprintf("{mid}key-%02d", number)))
		if err != nil || string(value) != fmt.Sprint(number) {
			t.Fatalf("{mid}key-%02d after the restore = %q, %v", number, value, err)
		}
	}
	t.Logf("200 of 200 writes from before the backup are there; 30 of 30 writes after it are gone (RPO); the 10 keys of the shard caught mid-move are on group %d", receiver)

	if _, err := restoredClient.Changes(feedShard, consumerPosition, 10, 0, ""); !errors.Is(err, kvraft.ErrFeedTrimmed) {
		t.Fatalf("a feed consumer at %d from the lost timeline: %v, want ErrFeedTrimmed (410, resync)", consumerPosition, err)
	}
	resyncAt, pairs, err := restoredClient.SnapshotShard(feedShard)
	if err != nil {
		t.Fatal(err)
	}
	early, late := 0, 0
	for _, pair := range pairs {
		switch {
		case strings.HasPrefix(pair.Key, "{feed}early-"):
			early++
		case strings.HasPrefix(pair.Key, "{feed}late-"):
			late++
		}
	}
	if resyncAt < 1<<40 || early != 15 || late != 0 {
		t.Fatalf("resync snapshot at %d has %d early and %d late keys; want at >= 2^40, 15 and 0", resyncAt, early, late)
	}
	t.Logf("feed consumer at %d (lost timeline) got 410; resync snapshot at %d has the 15 events from before the backup", consumerPosition, resyncAt)

	bankCtx, stopBank = context.WithTimeout(ctx, 2*time.Second)
	afterReport := bank.Run(bankCtx)
	stopBank()
	if err := afterReport.Check(bank); err != nil {
		t.Fatalf("bank after the restore: %v (%v)", err, afterReport)
	}
	t.Logf("bank after the restore: %v", afterReport)

	recorder := linearizability.NewRecorder()
	workloadCtx, stopWorkload := context.WithTimeout(ctx, 3*time.Second)
	done := make(chan struct{})
	for clientNumber := range 4 {
		go func() {
			defer func() { done <- struct{}{} }()
			linearizability.RunKVWorkload(workloadCtx, clientNumber, kvclient.NewRemoteStore(dataAddresses(cluster)), linearizability.KVWorkload{Keys: 6, KeyPrefix: "lin-", Pause: 2 * time.Millisecond}, recorder)
		}()
	}
	for range 4 {
		<-done
	}
	stopWorkload()
	history := recorder.History()
	if result := linearizability.Check(linearizability.KVModel, history, time.Minute); result != linearizability.Ok {
		t.Fatalf("post-restore workload (%d operations): %v", len(history), result)
	}
	t.Logf("post-restore workload: %d operations, linearizable", len(history))

	staleArguments := slices.Clone(cluster.groups[receiver][2].arguments)
	for position, argument := range staleArguments {
		if argument == "--dir" {
			staleArguments[position+1] = staleDisk
		}
	}
	cluster.groups[receiver][2].kill()
	stale := exec.Command(cluster.binary, staleArguments...)
	stale.Env = append(os.Environ(), cluster.environment...)
	var staleOutput bytes.Buffer
	stale.Stdout, stale.Stderr = &staleOutput, &staleOutput
	if err := stale.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- stale.Wait() }()
	select {
	case err := <-exited:
		if err == nil || !strings.Contains(staleOutput.String(), current.ID) {
			t.Fatalf("a disk from before the restore: exit %v\n%s", err, staleOutput.String())
		}
	case <-time.After(15 * time.Second):
		stale.Process.Kill()
		t.Fatal("a node with a disk from before the restore kept running")
	}
	t.Log("a disk from before the restore refuses to start")
	cluster.groups[receiver][2].start(t)

	wiped := cluster.groups[1][0]
	wiped.kill()
	os.RemoveAll(wiped.dataDir)
	wiped.setDataDir(t.TempDir())
	wiped.start(t)
	leaderStatus := cluster.waitForStatus(1, "a leader", func(kvhttp.Status) bool { return true })
	leaderCommit, _ := metricValue(cluster.groups[1][leaderStatus.ID].httpAddr, `yad_raft_commit_index{group="1"}`)
	waitForMetric(t, wiped.httpAddr, `yad_raft_last_applied{group="1"}`, func(value float64) bool { return value >= leaderCommit }, "caught up after a second wipe")
	t.Log("a node wiped again after the restore waited for the leader and caught up (its fresh start was already claimed)")

	restoreAgain(t, cluster, current)
}

func restoreAgain(t *testing.T, cluster *restoreCluster, first backup.Restore) {
	t.Helper()
	ctx := context.Background()
	client := kvclient.NewRemoteStore(dataAddresses(cluster))
	putNumbered(t, client, "second", 50)
	for _, gid := range []int{1, 2} {
		cluster.waitForStatus(gid, "settled", func(nodeStatus kvhttp.Status) bool { return len(nodeStatus.Moving) == 0 })
	}
	manifest := cluster.postBackup(cluster.groups[1][0].httpAddr)
	cluster.destroyEveryDisk()
	output, err := cluster.tool("--restore-from-s3", manifest.ID, "--controller", cluster.controllerFlag())
	if err != nil {
		t.Fatalf("restoring a backup taken after a restore: %v\n%s", err, output)
	}
	second, found, err := backup.ReadCurrent(ctx, cluster.objects)
	if err != nil || !found || second.Backup != manifest.ID || second.Generation != first.Generation+1 {
		t.Fatalf("second restore marker %+v, %v, %v; want backup %s at generation %d", second, found, err, manifest.ID, first.Generation+1)
	}
	cluster.startEvery()
	for _, gid := range []int{1, 2} {
		cluster.waitForStatus(gid, "the second incarnation", func(nodeStatus kvhttp.Status) bool {
			return nodeStatus.Incarnation == second.ID && len(nodeStatus.Moving) == 0
		})
	}
	restored := kvclient.NewRemoteStore(dataAddresses(cluster))
	expectNumbered(t, restored, "before", 200)
	expectNumbered(t, restored, "second", 50)
	resyncAt, _, err := restored.SnapshotShard(shardctrl.ShardOf([]byte("{feed}")))
	if err != nil || resyncAt < 2<<40 {
		t.Fatalf("snapshot after the second restore at %d, %v; want at least 2^41", resyncAt, err)
	}
	t.Logf("a backup taken after the first restore restored as generation %d: 200 + 50 keys back, clocks at %d", second.Generation, resyncAt)
}

func brokenManifests(t *testing.T, cluster *restoreCluster, good backup.Manifest) {
	t.Helper()
	ctx := context.Background()
	write := func(manifest backup.Manifest) {
		encoded, _ := json.Marshal(manifest)
		if err := cluster.objects.Put(ctx, backup.ManifestKey(manifest.ID), encoded); err != nil {
			t.Fatal(err)
		}
	}
	missingGroup := good
	missingGroup.ID = "test-missing-group"
	missingGroup.Groups = slices.Clone(good.Groups)
	missingGroup.Groups[1].Object = "backups/test-missing-group/groups/2.snap"
	write(missingGroup)
	if output, err := cluster.tool("--restore-from-s3", missingGroup.ID); err == nil || !strings.Contains(output, "is missing") {
		t.Fatalf("a manifest pointing at a missing group object: %v\n%s", err, output)
	}
	noController := good
	noController.ID = "test-no-controller"
	noController.Controller = nil
	write(noController)
	if output, err := cluster.tool("--restore-from-s3", noController.ID); err == nil || !strings.Contains(output, "controller") {
		t.Fatalf("a backup without the controller's configs: %v\n%s", err, output)
	}
	if current, found, _ := backup.ReadCurrent(ctx, cluster.objects); found {
		t.Fatalf("a refused restore still wrote the restore marker %+v", current)
	}
	t.Log("refused: a manifest pointing at a missing group object; a backup without the controller's configs")
}
