package client

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func TestUpdateCommits(t *testing.T) {
	client, ctx := dial(t), context.Background()
	err := client.Update(ctx, func(txn *Txn) error {
		if err := txn.Put("{cart}apples", []byte("3")); err != nil {
			return err
		}
		return txn.Put("{cart}pears", []byte("2"))
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	pairs, err := client.Scan(ctx, "{cart}", 10)
	if err != nil || len(pairs) != 2 {
		t.Fatalf("Scan after Update = %v, %v; want both keys", pairs, err)
	}
}

func TestCallbackErrorCommitsNothingAndIsNotRetried(t *testing.T) {
	client, ctx := dial(t), context.Background()
	errBoom := errors.New("boom")
	calls := 0
	err := client.Update(ctx, func(txn *Txn) error {
		calls++
		if err := txn.Put("{failed}key", []byte("written")); err != nil {
			return err
		}
		return errBoom
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("Update = %v, want the callback's error", err)
	}
	if calls != 1 {
		t.Fatalf("the callback ran %d times, want 1: a callback error is not a conflict", calls)
	}
	if _, err := client.Get(ctx, "{failed}key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after a failed Update = %v, want ErrNotFound", err)
	}
}

func TestConcurrentTransfersKeepTheTotal(t *testing.T) {
	client, ctx := dial(t), context.Background()
	accounts := []string{"{bank}a", "{bank}b", "{bank}c", "{bank}d"}
	for _, account := range accounts {
		if err := client.Put(ctx, account, []byte("1000")); err != nil {
			t.Fatal(err)
		}
	}
	var workers sync.WaitGroup
	var gaveUp atomic.Int64
	failures := make(chan error, 8)
	for worker := range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for transfer := range 25 {
				from, to := accounts[(worker+transfer)%4], accounts[(worker+transfer+1)%4]
				err := client.Update(ctx, func(txn *Txn) error {
					fromBalance, err := balance(txn, from)
					if err != nil {
						return err
					}
					toBalance, err := balance(txn, to)
					if err != nil {
						return err
					}
					if err := txn.Put(from, []byte(strconv.Itoa(fromBalance-7))); err != nil {
						return err
					}
					return txn.Put(to, []byte(strconv.Itoa(toBalance+7)))
				})
				if errors.Is(err, ErrConflict) {
					gaveUp.Add(1)
				} else if err != nil {
					failures <- err
					return
				}
			}
		}()
	}
	workers.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a transfer failed: %v", err)
	}
	total := 0
	for _, account := range accounts {
		value, err := client.Get(ctx, account)
		if err != nil {
			t.Fatal(err)
		}
		amount, _ := strconv.Atoi(string(value))
		total += amount
	}
	if total != 4000 {
		t.Fatalf("the total after 200 transfers (%d gave up on conflicts) is %d, want 4000", gaveUp.Load(), total)
	}
	if gaveUp.Load() > 20 {
		t.Fatalf("%d of 200 transfers gave up after 10 conflicts; retrying should get far more through", gaveUp.Load())
	}
}

func balance(txn *Txn, account string) (int, error) {
	value, err := txn.Get(account)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(value))
}

func TestSerializableRefusesWriteSkew(t *testing.T) {
	client, ctx := dial(t), context.Background()
	for _, doctor := range []string{"{ward}alice", "{ward}bob"} {
		if err := client.Put(ctx, doctor, []byte("on call")); err != nil {
			t.Fatal(err)
		}
	}
	var bothHaveRead sync.WaitGroup
	bothHaveRead.Add(2)
	var firstAttempts [2]atomic.Bool
	goOffCall := func(index int, self string) error {
		return client.Update(ctx, func(txn *Txn) error {
			onCall := 0
			for _, doctor := range []string{"{ward}alice", "{ward}bob"} {
				value, err := txn.Get(doctor)
				if err != nil {
					return err
				}
				if string(value) == "on call" {
					onCall++
				}
			}
			if firstAttempts[index].CompareAndSwap(false, true) {
				bothHaveRead.Done()
				bothHaveRead.Wait()
			}
			if onCall < 2 {
				return nil
			}
			return txn.Put(self, []byte("off"))
		}, Serializable())
	}
	results := make(chan error, 2)
	go func() { results <- goOffCall(0, "{ward}alice") }()
	go func() { results <- goOffCall(1, "{ward}bob") }()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatalf("Update: %v", err)
		}
	}
	stillOnCall := 0
	for _, doctor := range []string{"{ward}alice", "{ward}bob"} {
		value, _ := client.Get(ctx, doctor)
		if string(value) == "on call" {
			stillOnCall++
		}
	}
	if stillOnCall != 1 {
		t.Fatalf("%d doctors still on call, want exactly 1: serializable must stop both going off call", stillOnCall)
	}
}

func TestATxnRefusesUseAfterUpdateReturns(t *testing.T) {
	client, ctx := dial(t), context.Background()
	var kept *Txn
	if err := client.Update(ctx, func(txn *Txn) error {
		kept = txn
		return txn.Put("{late}key", []byte("in time"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := kept.Put("{late}key", []byte("too late")); !errors.Is(err, ErrTxnDone) {
		t.Fatalf("Put after Update returned = %v, want ErrTxnDone", err)
	}
	if _, err := kept.Get("{late}key"); !errors.Is(err, ErrTxnDone) {
		t.Fatalf("Get after Update returned = %v, want ErrTxnDone", err)
	}
	if value, _ := client.Get(ctx, "{late}key"); string(value) != "in time" {
		t.Fatalf("the key holds %q, want the committed value", value)
	}
}
