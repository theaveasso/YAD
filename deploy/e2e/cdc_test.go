//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	cdcDuration   = 45 * time.Second
	cdcKillAfter  = 10 * time.Second
	cdcMoveAfter  = 20 * time.Second
	cdcBackAfter  = 32 * time.Second
	cdcCatchUp    = time.Minute
	cdcSlowDelay  = 30 * time.Millisecond
	cdcWriters    = 3
	cdcKeysPerTag = 20
)

type cdcView struct {
	delay atomic.Int64

	mu       sync.Mutex
	values   map[string]string
	position uint64
	resets   int
	events   int
}

func (view *cdcView) Reset(shard int, at uint64, pairs []kvraft.SnapshotPair) error {
	view.mu.Lock()
	defer view.mu.Unlock()
	view.values, view.position = map[string]string{}, at
	for _, pair := range pairs {
		view.values[pair.Key] = pair.Value
	}
	view.resets++
	return nil
}

func (view *cdcView) Apply(event kvraft.ChangeEvent) error {
	time.Sleep(time.Duration(view.delay.Load()))
	view.mu.Lock()
	defer view.mu.Unlock()
	if event.Ts != view.position+1 {
		return fmt.Errorf("event %d after position %d", event.Ts, view.position)
	}
	for _, write := range event.Writes {
		if write.Delete {
			delete(view.values, write.Key)
		} else {
			view.values[write.Key] = write.Value
		}
	}
	view.position = event.Ts
	view.events++
	return nil
}

func (view *cdcView) state() (map[string]string, uint64) {
	view.mu.Lock()
	defer view.mu.Unlock()
	copied := make(map[string]string, len(view.values))
	for key, value := range view.values {
		copied[key] = value
	}
	return copied, view.position
}

func moveShard(t *testing.T, shard, group int) {
	t.Helper()
	body := fmt.Sprintf(`{"shard":%d,"group":%d}`, shard, group)
	for range 10 {
		for _, podName := range groupPods(controllerGroup) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := exec.CommandContext(ctx, "kubectl", "--context", kubeContext, "exec", podName, "--", "wget", "-qO-", "-T", "3", "--post-data", body, "localhost:8000/ctrl/move").Run()
			cancel()
			if err == nil {
				return
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("no controller replica accepted the move of shard %d to group %d", shard, group)
}

func waitForShardOwner(t *testing.T, shard, group int) {
	t.Helper()
	deadline := time.Now().Add(migrationLimit)
	for time.Now().Before(deadline) {
		config := latestConfig(t)
		if config.Shards[shard] == group && settledOn(t, config) {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("shard %d did not settle on group %d within %v", shard, group, migrationLimit)
}

func writeCDCWorkload(ctx context.Context, tag string, writer int) (writes int) {
	store := kvclient.NewRemoteStore([]string{clientAddress})
	defer store.Close()
	key := func() []byte { return []byte(tag + "k" + strconv.Itoa(rand.IntN(cdcKeysPerTag))) }
	for index := 0; ctx.Err() == nil; index++ {
		value := []byte(fmt.Sprintf("w%d-%d", writer, index))
		var err error
		switch rand.IntN(4) {
		case 0:
			err = store.Delete(key())
		case 1:
			var txn *kvclient.RemoteTxn
			if txn, err = store.Begin(key(), kvraft.IsolationSnapshot); err == nil {
				txn.Put(key(), value)
				txn.Delete(key())
				_, err = txn.Commit()
			}
		default:
			err = store.Put(key(), value)
		}
		if err == nil {
			writes++
		}
		time.Sleep(5 * time.Millisecond)
	}
	return writes
}

func waitForFeedPosition(t *testing.T, store *kvclient.RemoteStore, shard int, view *cdcView, name string) uint64 {
	t.Helper()
	deadline := time.Now().Add(cdcCatchUp)
	for {
		_, position := view.state()
		batch, err := store.Changes(shard, position, 1, 0, "")
		if err == nil && batch.Clock == position {
			return position
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s consumer still at %d after %v (feed clock %d, %v)", name, position, cdcCatchUp, batch.Clock, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func expectViewEqualsDatabase(t *testing.T, store *kvclient.RemoteStore, shard int, tag string, view *cdcView, name string) {
	t.Helper()
	values, position := view.state()
	at, pairs, err := store.SnapshotShard(shard)
	if err != nil {
		t.Fatal(err)
	}
	if at != position {
		t.Errorf("%s consumer at %d, snapshot at %d", name, position, at)
	}
	if len(pairs) != len(values) {
		t.Errorf("%s consumer holds %d keys of shard %d, the snapshot %d", name, len(values), shard, len(pairs))
	}
	for _, pair := range pairs {
		if values[pair.Key] != pair.Value {
			t.Errorf("%s consumer: %s = %q, snapshot %q", name, pair.Key, values[pair.Key], pair.Value)
		}
	}
	for index := range cdcKeysPerTag {
		key := tag + "k" + strconv.Itoa(index)
		want, err := store.Get([]byte(key))
		got, found := values[key]
		if errors.Is(err, kv.ErrNotFound) && found || err == nil && got != string(want) {
			t.Errorf("%s consumer: GET %s = %q, %v; consumer %q (found %v)", name, key, want, err, got, found)
		}
	}
}

func TestE2EChangeFeedSurvivesLeaderKillAndMove(t *testing.T) {
	waitForPrometheusToScrapeYAD(t)
	tag := "{cdc-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "}"
	shard := shardctrl.ShardOf([]byte(tag))
	config := latestConfig(t)
	for deadline := time.Now().Add(time.Minute); len(config.Groups) < 2 && time.Now().Before(deadline); config = latestConfig(t) {
		time.Sleep(time.Second)
	}
	owner := config.Shards[shard]
	target := 0
	for _, group := range config.GroupIDs() {
		if group != owner {
			target = group
			break
		}
	}
	if target == 0 {
		t.Fatal("the change-feed test needs at least two data groups")
	}
	_, termBefore := waitForGroupLeader(t, owner, 1)

	store := kvclient.NewRemoteStore([]string{clientAddress})
	defer store.Close()
	live, slow := &cdcView{}, &cdcView{}
	slow.delay.Store(int64(cdcSlowDelay))
	consumers, stopConsumers := context.WithCancel(context.Background())
	defer stopConsumers()
	failures := make(chan error, 2)
	var following sync.WaitGroup
	for _, consumer := range []struct {
		name string
		view *cdcView
	}{{"e2e-cdc-live", live}, {"e2e-cdc-slow", slow}} {
		following.Add(1)
		go func() {
			defer following.Done()
			follower := kvclient.NewRemoteStore([]string{clientAddress})
			defer follower.Close()
			if err := follower.FollowShard(consumers, shard, 0, true, consumer.name, consumer.view); err != nil && consumers.Err() == nil {
				failures <- fmt.Errorf("%s: %w", consumer.name, err)
			}
		}()
	}

	ctx, cancel := context.WithTimeout(context.Background(), cdcDuration)
	defer cancel()
	started := time.Now()
	writeCounts := make([]int, cdcWriters)
	var writing sync.WaitGroup
	for writer := range writeCounts {
		writing.Add(1)
		go func() {
			defer writing.Done()
			writeCounts[writer] = writeCDCWorkload(ctx, tag, writer)
		}()
	}
	time.Sleep(cdcKillAfter)
	leaderPod, _ := groupLeader(owner)
	if leaderPod == "" {
		t.Fatalf("group %d has no leader to delete", owner)
	}
	kubectl(t, "delete", "pod", leaderPod, "--wait=false")
	_, liveAtKill := live.state()
	time.Sleep(time.Until(started.Add(cdcMoveAfter)))
	moveShard(t, shard, target)
	_, slowAtMove := slow.state()
	clockAtMove := uint64(0)
	if batch, err := store.Changes(shard, math.MaxUint64, 1, 0, ""); err == nil {
		clockAtMove = batch.Clock
	}
	time.Sleep(time.Until(started.Add(cdcBackAfter)))
	moveShard(t, shard, owner)
	writing.Wait()
	slow.delay.Store(0)
	waitForShardOwner(t, shard, owner)
	waitForRollout(t)
	_, termAfter := waitForGroupLeader(t, owner, termBefore+1)
	if err := store.Put([]byte(tag+"barrier"), []byte("last write")); err != nil {
		t.Fatal(err)
	}

	livePosition := waitForFeedPosition(t, store, shard, live, "live")
	slowPosition := waitForFeedPosition(t, store, shard, slow, "slow")
	stopConsumers()
	following.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	expectViewEqualsDatabase(t, store, shard, tag, live, "live")
	expectViewEqualsDatabase(t, store, shard, tag, slow, "slow")
	writes := 0
	for _, count := range writeCounts {
		writes += count
	}
	t.Logf("shard %d on group %d: %d acknowledged writes; leader %s deleted at +%v (term %d -> %d, live consumer at %d); moved to group %d at +%v (slow consumer at %d, shard clock about %d) and back at +%v; consumers caught up at %d and %d, %d and %d events applied",
		shard, owner, writes, leaderPod, cdcKillAfter, termBefore, termAfter, liveAtKill, target, cdcMoveAfter, slowAtMove, clockAtMove, cdcBackAfter, livePosition, slowPosition, live.events, slow.events)
	if live.events == 0 {
		t.Fatal("the live consumer applied no events")
	}

	time.Sleep(2 * dashboardStep)
	sent := queryRange(t, `sum(increase(yad_cdc_events_sent_total[1m]))`, started, time.Now())
	highest := 0.0
	for _, samples := range sent {
		highest = max(highest, samples[""])
	}
	if highest <= 0 {
		t.Errorf("Prometheus saw no change events sent during the run")
	}
	lags := queryRange(t, `max(yad_cdc_consumer_lag{consumer="e2e-cdc-slow"})`, started, time.Now())
	highestLag := 0.0
	for _, samples := range lags {
		highestLag = max(highestLag, samples[""])
	}
	t.Logf("Prometheus: at most %.0f events sent per minute; slow consumer lag up to %.0f events", highest, highestLag)
}
