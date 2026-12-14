package bench

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theaveasso/YAD/client"
	"github.com/theaveasso/YAD/local"
)

func startCluster(b *testing.B) *client.Client {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cluster, err := local.Start(ctx, local.Options{DataDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { cluster.Close() })
	db, err := client.Dial(cluster.Addresses())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

func BenchmarkClusterPut(b *testing.B) {
	db, ctx := startCluster(b), context.Background()
	value := make([]byte, 100)
	b.ResetTimer()
	for index := range b.N {
		if err := db.Put(ctx, fmt.Sprintf("key%08d", index), value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterPutParallel(b *testing.B) {
	db, ctx := startCluster(b), context.Background()
	value := make([]byte, 100)
	var next atomic.Int64
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(writers *testing.PB) {
		for writers.Next() {
			if err := db.Put(ctx, fmt.Sprintf("key%08d", next.Add(1)), value); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkClusterGet(b *testing.B) {
	db, ctx := startCluster(b), context.Background()
	for index := range 1000 {
		if err := db.Put(ctx, fmt.Sprintf("key%08d", index), []byte("value")); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for index := range b.N {
		if _, err := db.Get(ctx, fmt.Sprintf("key%08d", index%1000)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterUpdate(b *testing.B) {
	db, ctx := startCluster(b), context.Background()
	if err := db.Put(ctx, "{bench}counter", []byte("0")); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		err := db.Update(ctx, func(txn *client.Txn) error {
			value, err := txn.Get("{bench}counter")
			if err != nil {
				return err
			}
			count, err := strconv.Atoi(string(value))
			if err != nil {
				return err
			}
			return txn.Put("{bench}counter", []byte(strconv.Itoa(count+1)))
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
