//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

const (
	bankDuration  = 40 * time.Second
	bankKillAfter = 15 * time.Second
)

type e2eTxn struct{ *kvclient.RemoteTxn }

func (txn e2eTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

type e2eSession struct{ *kvclient.RemoteStore }

func (session e2eSession) Begin(key []byte) (txnworkload.Txn, error) {
	txn, err := session.RemoteStore.Begin(key, kvraft.IsolationSnapshot)
	if err != nil {
		return nil, err
	}
	return e2eTxn{txn}, nil
}

func beginThroughCluster(store *kvclient.RemoteStore) txnworkload.BeginWith {
	return func(key []byte, serializable bool) (txnworkload.Txn, error) {
		isolation := kvraft.IsolationSnapshot
		if serializable {
			isolation = kvraft.IsolationSerializable
		}
		txn, err := store.Begin(key, isolation)
		if err != nil {
			return nil, err
		}
		return e2eTxn{txn}, nil
	}
}

func TestE2EWriteSkewDependsOnIsolation(t *testing.T) {
	store := kvclient.NewRemoteStore([]string{clientAddress})
	defer store.Close()
	tag := "ward-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	underSnapshot, err := txnworkload.RunWriteSkew(beginThroughCluster(store), tag+"-si", false)
	if err != nil {
		t.Fatal(err)
	}
	underSerializable, err := txnworkload.RunWriteSkew(beginThroughCluster(store), tag+"-ser", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range append(underSnapshot.Steps, underSerializable.Steps...) {
		t.Log(step)
	}
	if underSnapshot.RuleHeld() || !underSnapshot.AliceCommitted || !underSnapshot.BobCommitted {
		t.Errorf("snapshot isolation: %+v; want both committed and nobody on call", underSnapshot)
	}
	if !underSerializable.RuleHeld() || underSerializable.BobCommitted || underSerializable.BobAbortReason != kvraft.AbortReadConflict {
		t.Errorf("serializable: %+v; want bob aborted with %s and one doctor on call", underSerializable, kvraft.AbortReadConflict)
	}
}

func waitForRangedCommits(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for inARow := 0; inARow < 20; {
		if time.Now().After(deadline) {
			t.Fatal("pods behind 127.0.0.1:8080 still report a protocol below the one ranged commits need")
		}
		var status kvhttp.Status
		response, err := http.Get("http://" + clientAddress + "/status")
		if err == nil {
			err = json.NewDecoder(response.Body).Decode(&status)
			response.Body.Close()
		}
		if err != nil || status.Protocol < raft.ProtocolLevel {
			inARow = 0
			time.Sleep(200 * time.Millisecond)
			continue
		}
		inARow++
	}
}

func TestE2EPhantomDependsOnIsolation(t *testing.T) {
	waitForRangedCommits(t)
	store := kvclient.NewRemoteStore([]string{clientAddress})
	defer store.Close()
	tag := "rooms-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	underSnapshot, err := txnworkload.RunPhantom(beginThroughCluster(store), tag+"-si", false)
	if err != nil {
		t.Fatal(err)
	}
	underSerializable, err := txnworkload.RunPhantom(beginThroughCluster(store), tag+"-ser", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range append(underSnapshot.Steps, underSerializable.Steps...) {
		t.Log(step)
	}
	if underSnapshot.RuleHeld() || !underSnapshot.AliceCommitted || !underSnapshot.BobCommitted {
		t.Errorf("snapshot isolation: %+v; want both bookings committed", underSnapshot)
	}
	if !underSerializable.RuleHeld() || underSerializable.BobCommitted || underSerializable.BobAbortReason != kvraft.AbortReadRangeConflict {
		t.Errorf("serializable: %+v; want bob aborted with %s and one booking", underSerializable, kvraft.AbortReadRangeConflict)
	}
}

func TestE2EBankTransfersSurviveLeaderKill(t *testing.T) {
	waitForPrometheusToScrapeYAD(t)
	tag := "bank-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	bank := txnworkload.Bank{
		Tag: tag, Accounts: 8, StartBalance: 100, MaxTransfer: 20,
		Transferrers: 4, Incrementers: 2, Auditors: 2, Pause: 5 * time.Millisecond,
		NewSession: func() txnworkload.Session { return e2eSession{kvclient.NewRemoteStore([]string{clientAddress})} },
	}
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()

	shard := shardctrl.ShardOf([]byte("{" + tag + "}"))
	owner := latestConfig(t).Shards[shard]
	_, before := waitForGroupLeader(t, owner, 1)
	ctx, cancel := context.WithTimeout(context.Background(), bankDuration)
	defer cancel()
	killed := make(chan string, 1)
	go func() {
		select {
		case <-ctx.Done():
			killed <- ""
			return
		case <-time.After(bankKillAfter):
		}
		leaderPod, _ := groupLeader(owner)
		if leaderPod != "" {
			kubectl(t, "delete", "pod", leaderPod, "--wait=false")
		}
		killed <- leaderPod
	}()
	started := time.Now()
	report := bank.Run(ctx)
	leaderPod := <-killed
	_, after := waitForGroupLeader(t, owner, before+1)
	waitForRollout(t)

	t.Logf("shard %d on group %d; leader %q deleted at +%v (term %d -> %d); %v", shard, owner, leaderPod, bankKillAfter, before, after, report)
	if leaderPod == "" {
		t.Fatal("no leader pod was deleted")
	}
	if err := report.Check(bank); err != nil {
		t.Fatal(err)
	}
	if report.Commits < 50 || report.Audits < 20 {
		t.Fatalf("only %d commits and %d audits in %v", report.Commits, report.Audits, bankDuration)
	}
	time.Sleep(2 * dashboardStep)
	commits := queryRange(t, `sum(increase(yad_txn_commits_total[1m]))`, started, time.Now())
	highest := 0.0
	for _, samples := range commits {
		highest = max(highest, samples[""])
	}
	if highest <= 0 {
		t.Errorf("Prometheus saw no transaction commits during the run")
	}
	t.Logf("Prometheus: at most %.0f commits per minute during the run", highest)
}
