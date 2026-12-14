package kvraft

import (
	"errors"
	"github.com/theaveasso/YAD/internal/kvclient"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/serialcheck"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	clientHistorySteps = 120
	clientHistorySeeds = 3
	clientHistoryOpen  = 3
)

type clientTxn struct {
	txn       *kvclient.RemoteTxn
	record    serialcheck.Txn
	stepsLeft int
	touched   []string
}

type clientHistory struct {
	t       *testing.T
	store   *kvclient.RemoteStore
	random  *rand.Rand
	records []serialcheck.Txn
	nextID  int
	aborts  int
}

func (run *clientHistory) touchedByIt(txn *clientTxn, key string) bool {
	return slices.Contains(txn.touched, key)
}

func (run *clientHistory) step(txn *clientTxn) {
	key := historyKey(run.random.IntN(historyKeys))
	switch run.random.IntN(4) {
	case 0:
		value, err := txn.txn.Get([]byte(tagged + key))
		if err != nil && !errors.Is(err, kv.ErrNotFound) {
			run.t.Fatal(err)
		}
		read := serialcheck.Read{Key: key, Saw: string(value)}
		if run.touchedByIt(txn, key) {
			read.Saw = txn.record.ID
		}
		txn.record.Reads = append(txn.record.Reads, read)
	case 1:
		first, last := run.random.IntN(historyKeys), run.random.IntN(historyKeys)
		start, end := historyKey(min(first, last)), historyKey(max(first, last)+1)
		limit := run.random.IntN(4)
		pairs, err := txn.txn.Scan(KeyRange{Start: []byte(tagged + start), End: []byte(tagged + end)}, limit)
		if err != nil {
			run.t.Fatal(err)
		}
		if limit > 0 && len(pairs) == limit {
			end = strings.TrimPrefix(string(pairs[len(pairs)-1].Key), tagged) + "\x00"
		}
		scan := serialcheck.Scan{Start: start, End: end, Saw: map[string]string{}}
		for _, pair := range pairs {
			scan.Saw[strings.TrimPrefix(string(pair.Key), tagged)] = string(pair.Value)
		}
		for _, own := range txn.touched {
			if own >= scan.Start && own < scan.End {
				scan.Saw[own] = txn.record.ID
			}
		}
		txn.record.Scans = append(txn.record.Scans, scan)
	case 2:
		txn.txn.Put([]byte(tagged+key), []byte(txn.record.ID))
		run.touch(txn, key, false)
	default:
		txn.txn.Delete([]byte(tagged + key))
		run.touch(txn, key, true)
	}
	txn.stepsLeft--
}

func (run *clientHistory) touch(txn *clientTxn, key string, deleted bool) {
	if !run.touchedByIt(txn, key) {
		txn.touched = append(txn.touched, key)
		txn.record.Writes = append(txn.record.Writes, key)
	}
	txn.record.Deletes = slices.DeleteFunc(txn.record.Deletes, func(candidate string) bool { return candidate == key })
	if deleted {
		txn.record.Deletes = append(txn.record.Deletes, key)
	}
}

func (run *clientHistory) finish(txn *clientTxn) {
	outcome, err := txn.txn.Commit()
	if err != nil {
		run.t.Fatalf("commit %s: %v", txn.record.ID, err)
	}
	txn.record.Committed, txn.record.CommitTs = outcome.Committed, outcome.CommitTs
	if len(txn.record.Writes) > 0 && !outcome.Committed {
		run.aborts++
	}
	run.records = append(run.records, txn.record)
}

func (run *clientHistory) plainWrite() {
	key := historyKey(run.random.IntN(historyKeys))
	run.nextID++
	if run.random.IntN(2) == 0 {
		if err := run.store.Put([]byte(tagged+key), []byte("p"+strconv.Itoa(run.nextID))); err != nil {
			run.t.Fatal(err)
		}
		return
	}
	if err := run.store.Delete([]byte(tagged + key)); err != nil {
		run.t.Fatal(err)
	}
}

func (run *clientHistory) plainWritesFromTheFeed() {
	transactions := map[uint64]bool{}
	for _, record := range run.records {
		if record.CommitTs > 0 {
			transactions[record.CommitTs] = true
		}
	}
	after := uint64(0)
	for {
		batch, err := run.store.Changes(taggedShard(), after, 0, 0, "history")
		if err != nil {
			run.t.Fatal(err)
		}
		for _, event := range batch.Events {
			after = event.Ts
			if transactions[event.Ts] || event.Txn {
				continue
			}
			write := event.Writes[0]
			record := serialcheck.Txn{ID: write.Value, Committed: true, CommitTs: event.Ts, Writes: []string{strings.TrimPrefix(write.Key, tagged)}}
			if write.Delete {
				record.ID, record.Deletes = "d"+strconv.FormatUint(event.Ts, 10), record.Writes
			}
			run.records = append(run.records, record)
		}
		if after >= batch.Clock {
			return
		}
	}
}

func clientHistoryRun(t *testing.T, seed uint64, steps int, isolation Isolation, dropCutRanges bool) ([]serialcheck.Txn, int) {
	cluster := newHTTPCluster(t)
	store := remoteStoreFor(cluster, cluster.leader())
	store.ScanPage, store.DropCutRanges = 2, dropCutRanges
	defer store.Close()
	run := &clientHistory{t: t, store: store, random: rand.New(rand.NewPCG(seed, seed+1))}
	var open []*clientTxn
	for range steps {
		if run.random.IntN(8) == 0 {
			run.plainWrite()
			continue
		}
		if len(open) == 0 || len(open) < clientHistoryOpen && run.random.IntN(3) == 0 {
			txn, err := store.Begin([]byte(tagged+"any"), isolation)
			if err != nil {
				t.Fatal(err)
			}
			run.nextID++
			open = append(open, &clientTxn{txn: txn, stepsLeft: 1 + run.random.IntN(4),
				record: serialcheck.Txn{ID: "t" + strconv.Itoa(run.nextID), Snapshot: txn.Snapshot().Snapshot}})
			continue
		}
		position := run.random.IntN(len(open))
		txn := open[position]
		if txn.stepsLeft > 0 {
			run.step(txn)
			continue
		}
		run.finish(txn)
		open = slices.Delete(open, position, position+1)
	}
	run.plainWritesFromTheFeed()
	return run.records, run.aborts
}

func clientHistoryCycles(t *testing.T, seeds, steps int, isolation Isolation, dropCutRanges bool) (found []string) {
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		records, aborts := clientHistoryRun(t, seed, steps, isolation, dropCutRanges)
		cycle, err := serialcheck.Check(records)
		t.Logf("seed %d: %d transactions and plain writes, %d aborts, cycle %v, error %v", seed, len(records), aborts, cycle, err)
		if err != nil || cycle != nil {
			found = append(found, "seed "+strconv.Itoa(int(seed)))
		}
	}
	return found
}

func TestClientHistoriesAreSerializable(t *testing.T) {
	if shardctrl.ShardOf([]byte(tagged+"h/0")) != taggedShard() {
		t.Fatal("history keys must share the tag's shard")
	}
	started := time.Now()
	if broken := clientHistoryCycles(t, clientHistorySeeds, clientHistorySteps, IsolationSerializable, false); len(broken) > 0 {
		t.Fatalf("not serializable: %v", broken)
	}
	t.Logf("%d seeds in %v", clientHistorySeeds, time.Since(started))
}

func TestClientHistoryCatchesAClientThatDropsCutRanges(t *testing.T) {
	if testing.Short() {
		t.Skip("about 30 s of HTTP histories; run without -short")
	}
	if found := clientHistoryCycles(t, 10, 300, IsolationSerializable, true); len(found) == 0 {
		t.Fatal("a client that records nothing for a cut scan produced only serializable histories")
	}
}
