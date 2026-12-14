// Transactions: concurrent bank transfers that never create or lose money.
//
// Each transfer reads two balances and writes both back. Run without a transaction, two transfers that read the
// same balance would both write it, and one of them would be lost. client.Update commits both writes or neither,
// and when another transfer changed a balance first, it runs the transfer again on fresh balances.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/theaveasso/YAD/client"
	"github.com/theaveasso/YAD/local"
)

var accounts = []string{"{bank}alice", "{bank}bob", "{bank}carol", "{bank}dave"}

const (
	openingBalance      = 1000
	workers             = 8
	transfersPerWorker  = 25
	largestTransferable = 50
)

func main() {
	addresses := flag.String("addr", "", "replica addresses, comma-separated; empty starts a cluster in this process")
	flag.Parse()
	if err := run(context.Background(), *addresses); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addresses string) error {
	if addresses == "" {
		cluster, err := local.Start(ctx, local.Options{})
		if err != nil {
			return err
		}
		defer cluster.Close()
		addresses = cluster.Addresses()
	}
	db, err := client.Dial(addresses)
	if err != nil {
		return err
	}
	defer db.Close()

	for _, account := range accounts {
		if err := db.Put(ctx, account, []byte(strconv.Itoa(openingBalance))); err != nil {
			return err
		}
	}

	var committed, retried atomic.Int64
	var group sync.WaitGroup
	failures := make(chan error, workers)
	for range workers {
		group.Go(func() {
			for range transfersPerWorker {
				from, to := pickTwo()
				amount := 1 + rand.IntN(largestTransferable)
				attempts := 0
				err := db.Update(ctx, func(txn *client.Txn) error {
					attempts++
					return transfer(txn, from, to, amount)
				})
				if errors.Is(err, client.ErrConflict) {
					continue
				}
				if err != nil {
					failures <- err
					return
				}
				committed.Add(1)
				if attempts > 1 {
					retried.Add(1)
				}
			}
		})
	}
	group.Wait()
	close(failures)
	for err := range failures {
		return err
	}

	total := 0
	for _, account := range accounts {
		balance, err := db.Get(ctx, account)
		if err != nil {
			return err
		}
		amount, err := strconv.Atoi(string(balance))
		if err != nil {
			return err
		}
		fmt.Printf("  %s %d\n", account, amount)
		total += amount
	}
	if total != openingBalance*len(accounts) {
		return fmt.Errorf("the total is %d, want %d: a transfer was lost", total, openingBalance*len(accounts))
	}
	fmt.Printf("%d transfers, %d retried on conflict, total still %d\n", committed.Load(), retried.Load(), total)
	return nil
}

func pickTwo() (string, string) {
	order := rand.Perm(len(accounts))
	return accounts[order[0]], accounts[order[1]]
}

func transfer(txn *client.Txn, from, to string, amount int) error {
	fromBalance, err := balanceOf(txn, from)
	if err != nil {
		return err
	}
	toBalance, err := balanceOf(txn, to)
	if err != nil {
		return err
	}
	if fromBalance < amount {
		return nil
	}
	if err := txn.Put(from, []byte(strconv.Itoa(fromBalance-amount))); err != nil {
		return err
	}
	return txn.Put(to, []byte(strconv.Itoa(toBalance+amount)))
}

func balanceOf(txn *client.Txn, account string) (int, error) {
	value, err := txn.Get(account)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(value))
}
