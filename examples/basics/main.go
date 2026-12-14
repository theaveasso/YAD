// Basics: put, get, delete and scan.
//
//	go run ./examples/basics                 starts a cluster in this process
//	go run ./examples/basics -addr host:port talks to a running one
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/theaveasso/YAD/client"
	"github.com/theaveasso/YAD/local"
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

	if err := db.Put(ctx, "user/42", []byte("alice")); err != nil {
		return err
	}
	name, err := db.Get(ctx, "user/42")
	if err != nil {
		return err
	}
	fmt.Printf("get user/42 = %s\n", name)

	if err := db.Delete(ctx, "user/42"); err != nil {
		return err
	}
	if _, err := db.Get(ctx, "user/42"); !errors.Is(err, client.ErrNotFound) {
		return fmt.Errorf("get after delete = %v, want not found", err)
	}
	fmt.Println("get user/42 after delete: not found")

	notes := map[string]string{
		"{notes}2026-03-01": "buy milk",
		"{notes}2026-03-02": "call the bank",
		"{notes}2026-03-03": "water the plants",
	}
	for key, note := range notes {
		if err := db.Put(ctx, key, []byte(note)); err != nil {
			return err
		}
	}
	pairs, err := db.Scan(ctx, "{notes}2026-03-", 10)
	if err != nil {
		return err
	}
	for _, pair := range pairs {
		fmt.Printf("  %s  %s\n", pair.Key, pair.Value)
	}
	if len(pairs) != len(notes) {
		return fmt.Errorf("scan found %d notes, want %d", len(pairs), len(notes))
	}

	fmt.Println("put, get, delete and scan: ok")
	return nil
}
