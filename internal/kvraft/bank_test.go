package kvraft

import (
	"context"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvclient"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

type bankSession struct {
	*kvclient.RemoteStore
	isolation Isolation
}

func (session bankSession) Begin(key []byte) (txnworkload.Txn, error) {
	txn, err := session.RemoteStore.Begin(key, session.isolation)
	if err != nil {
		return nil, err
	}
	return bankTxn{txn}, nil
}

type bankTxn struct{ *kvclient.RemoteTxn }

func (txn bankTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

func newBank(addresses []string, isolation Isolation) txnworkload.Bank {
	return txnworkload.Bank{
		Tag: "bank", Accounts: 8, StartBalance: 100, MaxTransfer: 20,
		Transferrers: 4, Incrementers: 3, Auditors: 2, Pause: 2 * time.Millisecond,
		NewSession: func() txnworkload.Session {
			store := kvclient.NewRemoteStore(addresses)
			store.RetryFor = 2 * time.Second
			return bankSession{store, isolation}
		},
	}
}

func (cluster *shardedCluster) killLeadersOf(ctx context.Context, shard int, kills *int) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(700 * time.Millisecond):
		}
		config, _ := cluster.settledAt()
		cluster.mu.Lock()
		group := cluster.groups[config.Shards[shard]]
		cluster.mu.Unlock()
		if group == nil {
			continue
		}
		if leader := group.leader(); leader >= 0 && !group.isCrashed(leader) {
			cluster.crash(group, leader)
			*kills++
			select {
			case <-ctx.Done():
			case <-time.After(300 * time.Millisecond):
			}
			cluster.restart(group, leader)
		}
	}
}

func runBankUnderFaults(t *testing.T, options ServerOptions, isolation Isolation, configure func(*txnworkload.Bank)) (*txnworkload.Report, txnworkload.Bank) {
	t.Helper()
	cluster := newShardedCluster(t, options)
	cluster.unreliable = true
	cluster.keepStores = true
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	addresses := append(append([]string{}, first.addresses...), second.addresses...)
	bank := newBank(addresses, isolation)
	configure(&bank)
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()

	duration := 2 * nemesisDuration()
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	shard := shardctrl.ShardOf([]byte("{bank}"))
	var events []string
	kills, moves := 0, 0
	var running sync.WaitGroup
	running.Add(3)
	go func() {
		defer running.Done()
		cluster.nemesis(ctx, &events)
	}()
	go func() {
		defer running.Done()
		cluster.killLeadersOf(ctx, shard, &kills)
	}()
	go func() {
		defer running.Done()
		for range 2 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(duration / 3):
			}
			config, _ := cluster.settledAt()
			target := 1
			if config.Shards[shard] == 1 {
				target = 2
			}
			if cluster.controller.Move(ctx, shard, target) == nil {
				moves++
			}
		}
	}()
	report := bank.Run(ctx)
	running.Wait()
	t.Logf("%v; %d leader kills, %d moves of shard %d, %d nemesis events", report, kills, moves, shard, len(events))
	cluster.expectReplicasAgree(shard)
	if kills < 2 || moves < 2 {
		t.Errorf("only %d leader kills and %d moves happened during the workload", kills, moves)
	}
	return report, bank
}

func TestBankTransfersKeepTheTotalUnderFaults(t *testing.T) {
	skipFaultRunWhenShort(t)
	report, bank := runBankUnderFaults(t, ServerOptions{MaxRaftStateBytes: 8000, VersionRetention: time.Second, VacuumEvery: 250 * time.Millisecond}, IsolationSnapshot, func(*txnworkload.Bank) {})
	if err := report.Check(bank); err != nil {
		t.Fatal(err)
	}
	if report.Commits < 15 || report.Audits < 10 {
		t.Fatalf("only %d commits and %d audits finished", report.Commits, report.Audits)
	}
}

func TestBankCatchesLostUpdatesWithoutConflictCheck(t *testing.T) {
	cluster := newHTTPClusterWith(t, ServerOptions{skipWriteConflictCheck: true})
	var addresses []string
	for _, url := range cluster.urls {
		addresses = append(addresses, strings.TrimPrefix(url, "http://"))
	}
	bank := newBank(addresses, IsolationSnapshot)
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	report := bank.Run(ctx)
	err := report.Check(bank)
	if err == nil {
		t.Fatalf("with first-committer-wins switched off the bank workload found nothing wrong: %v", report)
	}
	t.Logf("caught, as it should be: %v", err)
}

func TestSerializableBankAndBookingsUnderFaults(t *testing.T) {
	skipFaultRunWhenShort(t)
	options := ServerOptions{MaxRaftStateBytes: 8000, VersionRetention: time.Second, VacuumEvery: 250 * time.Millisecond, MinIsolation: IsolationSerializable}
	report, bank := runBankUnderFaults(t, options, IsolationSerializable, func(bank *txnworkload.Bank) {
		bank.Incrementers, bank.Bookers, bank.Slots = 1, 2, 4
	})
	if err := report.Check(bank); err != nil {
		t.Fatal(err)
	}
}

func TestBookingsCatchPhantomsUnderSnapshotIsolation(t *testing.T) {
	cluster := newHTTPCluster(t)
	var addresses []string
	for _, url := range cluster.urls {
		addresses = append(addresses, strings.TrimPrefix(url, "http://"))
	}
	bank := newBank(addresses, IsolationSnapshot)
	bank.Transferrers, bank.Incrementers, bank.Bookers, bank.Slots = 0, 0, 4, 2
	setup := bank.NewSession()
	if err := bank.Setup(setup); err != nil {
		t.Fatal(err)
	}
	setup.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	report := bank.Run(ctx)
	err := report.Check(bank)
	if err == nil {
		t.Fatalf("under snapshot isolation the bookers never double-booked a slot: %v", report)
	}
	t.Logf("caught, as it should be: %v", err)
}

func TestSharedWriteSkewScenario(t *testing.T) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, 0, 1, 2)
	begin := func(key []byte, serializable bool) (txnworkload.Txn, error) {
		isolation := IsolationSnapshot
		if serializable {
			isolation = IsolationSerializable
		}
		txn, err := store.Begin(key, isolation)
		if err != nil {
			return nil, err
		}
		return bankTxn{txn}, nil
	}
	underSnapshot, err := txnworkload.RunWriteSkew(begin, "ward-si", false)
	if err != nil || underSnapshot.RuleHeld() {
		t.Fatalf("snapshot isolation: %+v, %v; want the rule broken", underSnapshot, err)
	}
	underSerializable, err := txnworkload.RunWriteSkew(begin, "ward-ser", true)
	if err != nil || !underSerializable.RuleHeld() || underSerializable.BobAbortReason != AbortReadConflict {
		t.Fatalf("serializable: %+v, %v; want the rule held and bob aborted", underSerializable, err)
	}
	for _, step := range append(underSnapshot.Steps, underSerializable.Steps...) {
		t.Log(step)
	}
}

func (cluster *shardedCluster) expectReplicasAgree(shard int) {
	cluster.t.Helper()
	config := cluster.waitSettledWhere(func(shardctrl.Config) bool { return true })
	cluster.mu.Lock()
	owner := cluster.groups[config.Shards[shard]]
	cluster.mu.Unlock()
	describe := func(server *Server) string {
		server.stateMu.RLock()
		defer server.stateMu.RUnlock()
		start, end := shardRange(shard)
		pairs, _ := server.store.Scan(start, end)
		clocks := server.state.clocks()
		var text strings.Builder
		fmt.Fprintf(&text, "clock %d:", clocks[shard])
		for _, pair := range appliedVersions(pairs, clocks) {
			fmt.Fprintf(&text, " %q=%q", pair.Key, pair.Value)
		}
		return text.String()
	}
	deadline := time.Now().Add(10 * time.Second * slowdown())
	for {
		servers := owner.liveServers()
		views := map[string]bool{}
		for _, server := range servers {
			views[describe(server)] = true
		}
		if len(views) == 1 && len(servers) == replicasPerGroup {
			return
		}
		if time.Now().After(deadline) {
			for view := range views {
				cluster.t.Logf("replica view: %.300s", view)
			}
			cluster.t.Fatalf("the %d live replicas of group %d still disagree on shard %d after %v", len(servers), owner.gid, shard, 10*time.Second*slowdown())
		}
		time.Sleep(100 * time.Millisecond)
	}
}
