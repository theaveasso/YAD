// Package txnworkload runs a bank of accounts through YAD transactions and checks snapshot isolation's promises.
package txnworkload

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

// Txn is one transaction of the system under test; Finish commits it.
type Txn interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	ScanPrefix(prefix []byte, limit int) ([]kv.KV, error)
	Finish() (committed bool, abortReason string, err error)
}

// Session begins transactions in the shard of a key.
type Session interface {
	Begin(key []byte) (Txn, error)
	Close() error
}

// Bank is the workload: Accounts accounts starting at StartBalance, all under one hash tag so they share a shard.
type Bank struct {
	Tag          string
	Accounts     int
	StartBalance int
	Transferrers int
	Incrementers int
	Auditors     int
	Pause        time.Duration
	NewSession   func() Session
	MaxTransfer  int
	Bookers      int
	Slots        int
}

// Report counts what happened; Check says whether an invariant broke.
type Report struct {
	mu sync.Mutex

	Commits          int
	Aborts           map[string]int
	UnknownOutcomes  int
	Audits           int
	AuditViolations  []string
	CounterAcked     int
	CounterUnknown   int
	FinalTotal       int
	FinalCounter     int
	FinalCheckFailed error

	Bookings          int
	Cancellations     int
	BookingViolations []string
}

func (bank Bank) account(number int) []byte {
	return []byte("{" + bank.Tag + "}acct-" + strconv.Itoa(number))
}

func (bank Bank) counter() []byte {
	return []byte("{" + bank.Tag + "}counter")
}

func (bank Bank) total() int {
	return bank.Accounts * bank.StartBalance
}

// Setup writes every account and the counter in one transaction.
func (bank Bank) Setup(session Session) error {
	txn, err := session.Begin(bank.counter())
	if err != nil {
		return err
	}
	for number := range bank.Accounts {
		txn.Put(bank.account(number), []byte(strconv.Itoa(bank.StartBalance)))
	}
	txn.Put(bank.counter(), []byte("0"))
	committed, reason, err := txn.Finish()
	if err == nil && !committed {
		err = fmt.Errorf("setup aborted: %s", reason)
	}
	return err
}

func readNumber(txn Txn, key []byte) (int, error) {
	value, err := txn.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(value))
}

func (report *Report) recordCommit(committed bool, reason string, err error) {
	switch {
	case err != nil:
		report.UnknownOutcomes++
	case committed:
		report.Commits++
	default:
		report.Aborts[reason]++
	}
}

func (bank Bank) transfer(session Session, report *Report) {
	from, to := rand.IntN(bank.Accounts), rand.IntN(bank.Accounts-1)
	if to >= from {
		to++
	}
	txn, err := session.Begin(bank.counter())
	if err != nil {
		return
	}
	fromBalance, err := readNumber(txn, bank.account(from))
	if err != nil {
		return
	}
	toBalance, err := readNumber(txn, bank.account(to))
	if err != nil {
		return
	}
	amount := 1 + rand.IntN(bank.MaxTransfer)
	if fromBalance < amount {
		return
	}
	txn.Put(bank.account(from), []byte(strconv.Itoa(fromBalance-amount)))
	txn.Put(bank.account(to), []byte(strconv.Itoa(toBalance+amount)))
	committed, reason, err := txn.Finish()
	report.mu.Lock()
	defer report.mu.Unlock()
	report.recordCommit(committed, reason, err)
}

func (bank Bank) increment(session Session, report *Report) {
	txn, err := session.Begin(bank.counter())
	if err != nil {
		return
	}
	value, err := readNumber(txn, bank.counter())
	if err != nil {
		return
	}
	txn.Put(bank.counter(), []byte(strconv.Itoa(value+1)))
	committed, reason, err := txn.Finish()
	report.mu.Lock()
	defer report.mu.Unlock()
	report.recordCommit(committed, reason, err)
	if err != nil {
		report.CounterUnknown++
	} else if committed {
		report.CounterAcked++
	}
}

func (bank Bank) sum(txn Txn) (int, error) {
	total := 0
	for number := range bank.Accounts {
		balance, err := readNumber(txn, bank.account(number))
		if err != nil {
			return 0, err
		}
		total += balance
	}
	return total, nil
}

func (bank Bank) audit(session Session, report *Report) {
	txn, err := session.Begin(bank.counter())
	if err != nil {
		return
	}
	total, err := bank.sum(txn)
	if err != nil {
		return
	}
	var doubleBooked []string
	if bank.Bookers > 0 {
		if doubleBooked, err = bank.doubleBookedSlots(txn); err != nil {
			return
		}
	}
	report.mu.Lock()
	defer report.mu.Unlock()
	report.Audits++
	if total != bank.total() {
		report.AuditViolations = append(report.AuditViolations, fmt.Sprintf("audit %d: total %d, want %d", report.Audits, total, bank.total()))
	}
	for _, slot := range doubleBooked {
		report.BookingViolations = append(report.BookingViolations, fmt.Sprintf("audit %d: %s", report.Audits, slot))
	}
}

func (bank Bank) loop(ctx context.Context, step func(Session, *Report), report *Report, running *sync.WaitGroup) {
	running.Add(1)
	go func() {
		defer running.Done()
		session := bank.NewSession()
		defer session.Close()
		for ctx.Err() == nil {
			step(session, report)
			time.Sleep(bank.Pause)
		}
	}()
}

// Run sends transfers, increments and audits until ctx ends, then reads the final state.
func (bank Bank) Run(ctx context.Context) *Report {
	report := &Report{Aborts: map[string]int{}}
	var running sync.WaitGroup
	for range bank.Transferrers {
		bank.loop(ctx, bank.transfer, report, &running)
	}
	for range bank.Incrementers {
		bank.loop(ctx, bank.increment, report, &running)
	}
	for range bank.Auditors {
		bank.loop(ctx, bank.audit, report, &running)
	}
	for range bank.Bookers {
		bank.loop(ctx, bank.book, report, &running)
	}
	running.Wait()
	report.FinalCheckFailed = bank.readFinal(report)
	return report
}

func (bank Bank) readFinal(report *Report) error {
	session := bank.NewSession()
	defer session.Close()
	var lastErr error
	for range 20 {
		txn, err := session.Begin(bank.counter())
		if err == nil {
			report.FinalTotal, err = bank.sum(txn)
		}
		if err == nil {
			report.FinalCounter, err = readNumber(txn, bank.counter())
		}
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	return lastErr
}

// Check returns the first broken invariant: money created or lost, a skewed snapshot, or a lost increment.
func (report *Report) Check(bank Bank) error {
	switch {
	case report.FinalCheckFailed != nil:
		return fmt.Errorf("could not read the final state: %w", report.FinalCheckFailed)
	case len(report.BookingViolations) > 0:
		return fmt.Errorf("%d audits saw a double booking, first: %s", len(report.BookingViolations), report.BookingViolations[0])
	case len(report.AuditViolations) > 0:
		return fmt.Errorf("%d audits saw a wrong total, first: %s", len(report.AuditViolations), report.AuditViolations[0])
	case report.FinalTotal != bank.total():
		return fmt.Errorf("final total %d, want %d", report.FinalTotal, bank.total())
	case report.FinalCounter < report.CounterAcked:
		return fmt.Errorf("lost update: counter is %d but %d increments were acknowledged", report.FinalCounter, report.CounterAcked)
	case report.FinalCounter > report.CounterAcked+report.CounterUnknown:
		return fmt.Errorf("counter is %d but only %d increments were acknowledged and %d unknown", report.FinalCounter, report.CounterAcked, report.CounterUnknown)
	}
	return nil
}

func (report *Report) String() string {
	return fmt.Sprintf("%d commits, aborts %v, %d unknown outcomes, %d audits, counter %d (acked %d, unknown %d), final total %d, %d bookings and %d cancellations committed",
		report.Commits, report.Aborts, report.UnknownOutcomes, report.Audits, report.FinalCounter, report.CounterAcked, report.CounterUnknown, report.FinalTotal, report.Bookings, report.Cancellations)
}
