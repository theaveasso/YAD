// Package bench compares the naive append-only log with the LSM engine.
//
//	go test -bench . -benchmem ./internal/bench/
//
// Both run with fsync OFF, so this measures data structures, not the disk's
// fsync speed. The LSM uses a 64 KiB memtable so most keys live in SSTables.
package bench

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/lsm"
	"github.com/theaveasso/YAD/internal/naive"
)

const preloadedKeys = 10_000

type engine struct {
	name string
	open func(b *testing.B, directory string) kv.Store
}

var engines = []engine{
	{"naive", func(b *testing.B, directory string) kv.Store {
		store, err := naive.Open(filepath.Join(directory, "naive.log"))
		if err != nil {
			b.Fatal(err)
		}
		return store
	}},
	{"lsm", func(b *testing.B, directory string) kv.Store {
		store, err := lsm.Open(directory, lsm.Options{MemtableBytes: 64 << 10, L0CompactionTrigger: 4, SyncWrites: false})
		if err != nil {
			b.Fatal(err)
		}
		return store
	}},
}

func keyFor(number int) []byte { return []byte(fmt.Sprintf("key%08d", number)) }

func BenchmarkPut(b *testing.B) {
	for _, current := range engines {
		b.Run(current.name, func(b *testing.B) {
			store := current.open(b, b.TempDir())
			defer store.Close()
			value := []byte("value-of-about-thirty-two-bytes!")
			number := 0
			for b.Loop() {
				if err := store.Put(keyFor(number), value); err != nil {
					b.Fatal(err)
				}
				number++
			}
		})
	}
}

func BenchmarkGet(b *testing.B) {
	for _, current := range engines {
		b.Run(current.name, func(b *testing.B) {
			store := current.open(b, b.TempDir())
			defer store.Close()
			for number := range preloadedKeys {
				if err := store.Put(keyFor(number), []byte("value")); err != nil {
					b.Fatal(err)
				}
			}
			number := 0
			for b.Loop() {
				if _, err := store.Get(keyFor(number % preloadedKeys)); err != nil {
					b.Fatal(err)
				}
				number += 7919 // jump around the keyspace
			}
		})
	}
}
