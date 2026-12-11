package kvraft

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/serialcheck"
)

const (
	historyKeys      = 6
	historySteps     = 300
	historyOpenLimit = 4
	historySeeds     = 30
)

type historyTxn struct {
	record    serialcheck.Txn
	snapshot  uint64
	stepsLeft int
	command   Command
}

type historyRun struct {
	t        *testing.T
	server   *Server
	random   *rand.Rand
	history  []serialcheck.Txn
	outcomes map[string]int
	nextID   int
}

func historyKey(index int) string {
	return "h/" + strconv.Itoa(index)
}

func (run *historyRun) begin() *historyTxn {
	run.nextID++
	snapshot := begin(run.t, run.server)
	return &historyTxn{record: serialcheck.Txn{ID: "t" + strconv.Itoa(run.nextID)}, snapshot: snapshot, stepsLeft: 1 + run.random.IntN(4)}
}

func (txn *historyTxn) ownWrite(key string) bool {
	return slices.Contains(txn.record.Writes, key)
}

func (run *historyRun) step(txn *historyTxn) {
	switch run.random.IntN(3) {
	case 0:
		key := historyKey(run.random.IntN(historyKeys))
		read := serialcheck.Read{Key: key, Saw: txn.record.ID}
		if !txn.ownWrite(key) {
			value, err := readAt(run.server, key, txn.snapshot)
			if err != nil && !errors.Is(err, kv.ErrNotFound) {
				run.t.Fatal(err)
			}
			read.Saw = value
		}
		txn.record.Reads = append(txn.record.Reads, read)
		txn.command.Reads = append(txn.command.Reads, []byte(tagged+key))
	case 1:
		first, last := run.random.IntN(historyKeys), run.random.IntN(historyKeys)
		scan := serialcheck.Scan{Start: historyKey(min(first, last)), End: historyKey(max(first, last) + 1), Saw: map[string]string{}}
		keyRange := KeyRange{Start: []byte(tagged + scan.Start), End: []byte(tagged + scan.End)}
		page, err := scanAt(run.server, keyRange, txn.snapshot, 0)
		if err != nil {
			run.t.Fatal(err)
		}
		for _, pair := range page.Pairs {
			scan.Saw[strings.TrimPrefix(pair.Key, tagged)] = pair.Value
		}
		for _, key := range txn.record.Writes {
			if key >= scan.Start && key < scan.End {
				scan.Saw[key] = txn.record.ID
			}
		}
		txn.record.Scans = append(txn.record.Scans, scan)
		txn.command.ReadRanges = append(txn.command.ReadRanges, keyRange)
	default:
		key := historyKey(run.random.IntN(historyKeys))
		if !txn.ownWrite(key) {
			txn.record.Writes = append(txn.record.Writes, key)
			txn.command.Writes = append(txn.command.Writes, TxnWrite{Key: []byte(tagged + key), Value: []byte(txn.record.ID)})
		}
	}
	txn.stepsLeft--
}

func (run *historyRun) finish(txn *historyTxn, isolation Isolation) {
	if len(txn.record.Writes) == 0 {
		txn.record.Committed = true
		run.outcomes["read-only"]++
		run.history = append(run.history, txn.record)
		return
	}
	command := txn.command
	command.Operation, command.Shard, command.Snapshot, command.Isolation = OperationCommit, taggedShard(), txn.snapshot, isolation
	command.ClientID, command.Sequence = uint64(run.nextID)+uint64(len(run.history))*1000, 1
	command.Key = routingKey(command)
	result := run.server.applyCommand(command)
	var outcome CommitOutcome
	if result.err != nil || json.Unmarshal(result.value, &outcome) != nil {
		run.t.Fatalf("commit %s: %s, %v", txn.record.ID, result.value, result.err)
	}
	txn.record.Committed, txn.record.CommitTs = outcome.Committed, outcome.CommitTs
	if outcome.Committed {
		run.outcomes[txnCommitted]++
	} else {
		run.outcomes[outcome.Reason]++
	}
	run.history = append(run.history, txn.record)
}

func randomHistory(t *testing.T, seed uint64, isolation Isolation, options ServerOptions) ([]serialcheck.Txn, map[string]int) {
	server := newStandaloneBareServer()
	server.options = options
	run := &historyRun{t: t, server: server, random: rand.New(rand.NewPCG(seed, seed)), outcomes: map[string]int{}}
	var open []*historyTxn
	for range historySteps {
		if len(open) == 0 || len(open) < historyOpenLimit && run.random.IntN(3) == 0 {
			open = append(open, run.begin())
			continue
		}
		position := run.random.IntN(len(open))
		txn := open[position]
		if txn.stepsLeft > 0 {
			run.step(txn)
			continue
		}
		run.finish(txn, isolation)
		open = slices.Delete(open, position, position+1)
	}
	return run.history, run.outcomes
}

func cyclesOver(t *testing.T, isolation Isolation, options ServerOptions) (cycles [][]serialcheck.Edge, outcomes map[string]int) {
	outcomes = map[string]int{}
	for seed := uint64(1); seed <= historySeeds; seed++ {
		history, counted := randomHistory(t, seed, isolation, options)
		for outcome, count := range counted {
			outcomes[outcome] += count
		}
		cycle, err := serialcheck.Check(history)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if cycle != nil {
			cycles = append(cycles, cycle)
		}
	}
	return cycles, outcomes
}

func TestRandomHistoriesAreSerializable(t *testing.T) {
	cycles, outcomes := cyclesOver(t, IsolationSerializable, ServerOptions{})
	t.Logf("serializable over %d seeds: %v", historySeeds, outcomes)
	if len(cycles) > 0 {
		t.Fatalf("%d of %d histories are not serializable, e.g. %v", len(cycles), historySeeds, cycles[0])
	}
}

func TestCheckerFindsCyclesWithoutValidation(t *testing.T) {
	cycles, outcomes := cyclesOver(t, IsolationSnapshot, ServerOptions{})
	t.Logf("snapshot isolation over %d seeds: %v; %d histories with a cycle", historySeeds, outcomes, len(cycles))
	if len(cycles) == 0 {
		t.Fatal("no cycle found under snapshot isolation")
	}
	cycles, outcomes = cyclesOver(t, IsolationSerializable, ServerOptions{skipRangeValidation: true})
	t.Logf("point reads only (M8) over %d seeds: %v; %d histories with a cycle", historySeeds, outcomes, len(cycles))
	if len(cycles) == 0 {
		t.Fatal("no cycle found with range validation switched off")
	}
	for _, cycle := range cycles {
		if !slices.ContainsFunc(cycle, func(edge serialcheck.Edge) bool { return edge.Kind == serialcheck.PredicateAntiDependency }) {
			t.Fatalf("with only range validation off, a cycle without a scan edge: %v", cycle)
		}
	}
	t.Logf("e.g. %v", cycles[0])
}
