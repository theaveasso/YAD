// Batch: count orders per customer over a snapshot.
//
// A batch job wants fixed input: if orders kept changing under it, the counts would mix two moments.
// client.Snapshot reads every key of a shard as of one position, so the job counts one consistent state
// while writers carry on.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/theaveasso/YAD/client"
	"github.com/theaveasso/YAD/local"
)

type order struct {
	Customer string `json:"customer"`
	Amount   int    `json:"amount"`
}

var customers = []string{"alice", "bob", "carol"}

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

	for id := 1; id <= 30; id++ {
		if err := placeOrder(ctx, db, id, customerOfOrder(id)); err != nil {
			return err
		}
	}

	snapshot, err := db.Snapshot(ctx, "{shop}")
	if err != nil {
		return err
	}
	if err := placeOrder(ctx, db, 31, "alice"); err != nil {
		return err
	}

	ordersPerCustomer := map[string]int{}
	spentPerCustomer := map[string]int{}
	for _, pair := range snapshot.Pairs {
		if !strings.HasPrefix(pair.Key, "{shop}order/") {
			continue
		}
		var placed order
		if err := json.Unmarshal(pair.Value, &placed); err != nil {
			return fmt.Errorf("%s: %w", pair.Key, err)
		}
		ordersPerCustomer[placed.Customer]++
		spentPerCustomer[placed.Customer] += placed.Amount
	}
	for _, customer := range customers {
		fmt.Printf("  %-5s %2d orders, %4d spent\n", customer, ordersPerCustomer[customer], spentPerCustomer[customer])
	}
	fmt.Printf("orders per customer over a snapshot at position %d: alice=%d bob=%d carol=%d\n",
		snapshot.Position, ordersPerCustomer["alice"], ordersPerCustomer["bob"], ordersPerCustomer["carol"])
	return nil
}

func customerOfOrder(id int) string {
	switch {
	case id <= 12:
		return "alice"
	case id <= 22:
		return "bob"
	default:
		return "carol"
	}
}

func placeOrder(ctx context.Context, db *client.Client, id int, customer string) error {
	value, err := json.Marshal(order{Customer: customer, Amount: 10 * id})
	if err != nil {
		return err
	}
	return db.Put(ctx, fmt.Sprintf("{shop}order/%03d", id), value)
}
