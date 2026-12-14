package kvraft

import (
	"context"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvclient"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const feedTag = "{cdc}"

type slowView struct {
	*mapView
	delay   *atomic.Int64
	paused  *atomic.Bool
	blocked *atomic.Bool
}

func (view slowView) Apply(event ChangeEvent) error {
	time.Sleep(time.Duration(view.delay.Load()))
	if view.paused.Load() {
		view.blocked.Store(true)
	}
	for view.paused.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	return view.mapView.Apply(event)
}

type feedReport struct {
	writes, kills, moves, resets int
	slowResets                   int
	slowBehindAtMoves            []uint64

	mu       sync.Mutex
	problems []string
}

func (report *feedReport) problem(format string, arguments ...any) {
	report.mu.Lock()
	defer report.mu.Unlock()
	report.problems = append(report.problems, fmt.Sprintf(format, arguments...))
}

func (report *feedReport) problemCount() int {
	report.mu.Lock()
	defer report.mu.Unlock()
	return len(report.problems)
}

func writeFeedWorkload(ctx context.Context, store *kvclient.RemoteStore, writer int, written *sync.Map) int {
	writes := 0
	for index := 0; ctx.Err() == nil; index++ {
		key := feedTag + "k" + strconv.Itoa(rand.IntN(12))
		var err error
		switch rand.IntN(5) {
		case 0:
			err = store.Delete([]byte(key))
		case 1:
			key = "plain-" + strconv.Itoa(rand.IntN(40))
			err = store.Put([]byte(key), []byte(fmt.Sprintf("w%d-%d", writer, index)))
		case 2:
			var txn *kvclient.RemoteTxn
			if txn, err = store.Begin([]byte(key), IsolationSnapshot); err == nil {
				other := feedTag + "k" + strconv.Itoa(rand.IntN(12))
				txn.Put([]byte(key), []byte(fmt.Sprintf("t%d-%d", writer, index)))
				txn.Delete([]byte(other))
				written.Store(other, true)
				_, err = txn.Commit()
			}
		default:
			err = store.Put([]byte(key), []byte(fmt.Sprintf("w%d-%d", writer, index)))
		}
		written.Store(key, true)
		if err == nil {
			writes++
		}
	}
	return writes
}

func follow(ctx context.Context, store *kvclient.RemoteStore, shards []int, handler kvclient.FeedHandler, report *feedReport) *sync.WaitGroup {
	var running sync.WaitGroup
	for _, shard := range shards {
		running.Add(1)
		go func() {
			defer running.Done()
			if err := store.FollowShard(ctx, shard, 0, false, "", handler); err != nil && ctx.Err() == nil {
				report.problem("consumer of shard %d stopped: %v", shard, err)
			}
		}()
	}
	return &running
}

func allShards() []int {
	shards := make([]int, shardctrl.NumShards)
	for shard := range shards {
		shards[shard] = shard
	}
	return shards
}

func caughtUp(store *kvclient.RemoteStore, view *mapView, shards []int, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for _, shard := range shards {
		for {
			batch, err := store.Changes(shard, view.position(shard), 1, 0, "")
			if err == nil && batch.Clock == view.position(shard) {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("shard %d: consumer at %d, feed clock %d, %v", shard, view.position(shard), batch.Clock, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return nil
}

func compareWithDatabase(store *kvclient.RemoteStore, view *mapView, name string, written *sync.Map, report *feedReport) {
	for _, shard := range allShards() {
		at, pairs, err := store.SnapshotShard(shard)
		if err != nil {
			report.problem("%s: snapshot of shard %d: %v", name, shard, err)
			continue
		}
		if at != view.position(shard) {
			report.problem("%s: shard %d snapshot at %d, consumer at %d", name, shard, at, view.position(shard))
		}
		view.mu.Lock()
		if len(pairs) != len(view.values[shard]) {
			report.problem("%s: shard %d has %d keys, the consumer %d", name, shard, len(pairs), len(view.values[shard]))
		}
		for _, pair := range pairs {
			if got, found := view.values[shard][pair.Key]; !found || got != pair.Value {
				report.problem("%s: %s = %q in the snapshot, %q (found %v) in the consumer", name, pair.Key, pair.Value, got, found)
			}
		}
		view.mu.Unlock()
	}
	written.Range(func(key, _ any) bool {
		want, err := store.Get([]byte(key.(string)))
		got, found := view.value(key.(string))
		switch {
		case errors.Is(err, kv.ErrNotFound) && found, err == nil && (!found || got != string(want)):
			report.problem("%s: GET %s = %q, %v; the consumer has %q (found %v)", name, key, want, err, got, found)
		}
		return true
	})
}

func waitOrDone(ctx context.Context, duration time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(duration):
	}
}

// waitUntilTrimmedPast returns once the slow consumer is blocked mid-batch and the feed has trimmed past every position that batch can reach.
func waitUntilTrimmedPast(ctx context.Context, store *kvclient.RemoteStore, shard int, blocked *atomic.Bool) {
	for !blocked.Load() {
		if waitOrDone(ctx, 20*time.Millisecond); ctx.Err() != nil {
			return
		}
	}
	clock := uint64(0)
	for ctx.Err() == nil {
		if batch, err := store.Changes(shard, math.MaxUint64, 1, 0, ""); err == nil {
			clock = batch.Clock
			break
		}
		waitOrDone(ctx, 50*time.Millisecond)
	}
	for ctx.Err() == nil {
		if _, err := store.Changes(shard, clock, 1, 0, ""); errors.Is(err, ErrFeedTrimmed) {
			return
		}
		waitOrDone(ctx, 50*time.Millisecond)
	}
}

func runFeedUnderFaults(t *testing.T, options ServerOptions, duration time.Duration, pauseSlow bool) *feedReport {
	t.Helper()
	cluster := newShardedCluster(t, options)
	cluster.unreliable = true
	cluster.keepStores = true
	first := cluster.addGroup(1)
	second := cluster.addGroup(2)
	cluster.waitSettledWhere(func(config shardctrl.Config) bool { return len(config.Groups) == 2 })
	addresses := append(append([]string{}, first.addresses...), second.addresses...)
	newStore := func() *kvclient.RemoteStore {
		store := kvclient.NewRemoteStore(addresses)
		store.RetryFor = 2 * time.Second
		return store
	}
	shard := shardctrl.ShardOf([]byte(feedTag))
	report := &feedReport{}

	consumers, stopConsumers := context.WithCancel(context.Background())
	defer stopConsumers()
	live, slow := newMapView(), newMapView()
	liveStore, slowStore := newStore(), newStore()
	slowPaused, slowBlocked := &atomic.Bool{}, &atomic.Bool{}
	slowDelay := &atomic.Int64{}
	slowDelay.Store(int64(40 * time.Millisecond))
	liveRunning := follow(consumers, liveStore, allShards(), live, report)
	slowRunning := follow(consumers, slowStore, []int{shard}, slowView{slow, slowDelay, slowPaused, slowBlocked}, report)

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	var events []string
	var written sync.Map
	var running sync.WaitGroup
	running.Add(2)
	go func() {
		defer running.Done()
		cluster.nemesis(ctx, &events)
	}()
	go func() {
		defer running.Done()
		cluster.killLeadersOf(ctx, shard, &report.kills)
	}()
	running.Add(1)
	go func() {
		defer running.Done()
		pauseFor := 2 * options.ChangeRetention
		for move := range 2 {
			wait := duration / 3
			if pauseSlow && move == 0 {
				wait -= pauseFor
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			if pauseSlow && move == 0 {
				slowBlocked.Store(false)
				slowPaused.Store(true)
				select {
				case <-ctx.Done():
					slowPaused.Store(false)
					return
				case <-time.After(pauseFor):
				}
				go func() {
					defer slowPaused.Store(false)
					waitUntilTrimmedPast(ctx, liveStore, shard, slowBlocked)
				}()
			}
			config, _ := cluster.settledAt()
			target := 1
			if config.Shards[shard] == 1 {
				target = 2
			}
			if cluster.controller.Move(ctx, shard, target) == nil {
				report.moves++
				if batch, err := liveStore.Changes(shard, math.MaxUint64, 1, 0, ""); err == nil {
					report.slowBehindAtMoves = append(report.slowBehindAtMoves, batch.Clock-min(batch.Clock, slow.position(shard)))
				}
			}
		}
	}()
	writeCounts := make([]int, 3)
	for writer := range writeCounts {
		running.Add(1)
		go func() {
			defer running.Done()
			store := newStore()
			defer store.Close()
			writeCounts[writer] = writeFeedWorkload(ctx, store, writer, &written)
		}()
	}
	running.Wait()
	for _, count := range writeCounts {
		report.writes += count
	}
	cluster.waitSettled(30 * time.Second)
	slowDelay.Store(0)
	slowPaused.Store(false)

	checker := newStore()
	defer checker.Close()
	waitLimit := func() time.Duration {
		if report.problemCount() > 0 {
			return time.Second
		}
		return 20 * time.Second
	}
	for _, barrierShard := range allShards() {
		key := keyInShard(barrierShard)
		written.Store(string(key), true)
		if err := checker.Put(key, []byte("barrier")); err != nil {
			report.problem("barrier write to shard %d: %v", barrierShard, err)
		}
	}
	if err := caughtUp(checker, live, allShards(), waitLimit()); err != nil {
		report.problem("live consumer: %v", err)
	}
	if err := caughtUp(checker, slow, []int{shard}, waitLimit()); err != nil {
		report.problem("slow consumer: %v", err)
	}
	stopConsumers()
	liveRunning.Wait()
	slowRunning.Wait()
	compareWithDatabase(checker, live, "live consumer", &written, report)

	late := newMapView()
	lateCtx, stopLate := context.WithCancel(context.Background())
	lateRunning := follow(lateCtx, newStore(), allShards(), late, report)
	if err := caughtUp(checker, late, allShards(), waitLimit()); err != nil {
		report.problem("late consumer from position 0: %v", err)
	}
	stopLate()
	lateRunning.Wait()
	compareWithDatabase(checker, late, "late consumer", &written, report)

	slow.mu.Lock()
	slowValues, slowPosition := slow.values[shard], slow.positions[shard]
	slow.mu.Unlock()
	if slowPosition != late.position(shard) || fmt.Sprint(slowValues) != fmt.Sprint(late.values[shard]) {
		report.problem("slow consumer of shard %d at %d differs from the late consumer at %d", shard, slowPosition, late.position(shard))
	}
	report.resets = live.resets + slow.resets + late.resets
	report.slowResets = slow.resets
	t.Logf("%d acknowledged writes, %d events in the {cdc} shard, %d leader kills, %d moves of shard %d (slow consumer behind by %v events at the moves), %d nemesis events, %d resyncs, %d problems",
		report.writes, late.position(shard), report.kills, report.moves, shard, report.slowBehindAtMoves, len(events), report.resets, report.problemCount())
	return report
}

func feedFaultOptions() ServerOptions {
	return ServerOptions{MaxRaftStateBytes: 8000, VersionRetention: time.Second, VacuumEvery: 250 * time.Millisecond}
}

func TestChangeFeedUnderFaults(t *testing.T) {
	skipFaultRunWhenShort(t)
	report := runFeedUnderFaults(t, feedFaultOptions(), 2*nemesisDuration(), false)
	for _, problem := range report.problems {
		t.Error(problem)
	}
	if report.kills < 2 || report.moves < 2 {
		t.Errorf("only %d leader kills and %d moves happened during the workload", report.kills, report.moves)
	}
}

func TestChangeFeedTrimsAndResyncsUnderFaults(t *testing.T) {
	skipFaultRunWhenShort(t)
	options := feedFaultOptions()
	options.VersionRetention, options.ChangeRetention = 500*time.Millisecond, time.Second
	report := runFeedUnderFaults(t, options, 2*nemesisDuration(), true)
	for _, problem := range report.problems {
		t.Error(problem)
	}
	if report.moves == 0 || report.slowResets == 0 {
		t.Errorf("%d moves, %d resyncs of the slow consumer: it was paused across a move, past the feed's retention, so it must have resynced", report.moves, report.slowResets)
	}
}

func TestChangeFeedCatchesALostMove(t *testing.T) {
	skipFaultRunWhenShort(t)
	options := feedFaultOptions()
	options.dropMovedFeed = true
	options.VersionRetention = time.Minute
	report := runFeedUnderFaults(t, options, nemesisDuration(), false)
	if report.moves == 0 {
		t.Fatal("the shard never moved, so nothing could be dropped")
	}
	if len(report.problems) == 0 {
		t.Fatal("with the feed dropped on every shard move, no consumer noticed anything")
	}
	t.Logf("caught, as it should be: %s", report.problems[0])
}
