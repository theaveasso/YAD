package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

func TestAnEmptyKeyIsErrEmptyKey(t *testing.T) {
	if err := dial(t).Put(context.Background(), "", []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Put with an empty key = %v, want ErrEmptyKey", err)
	}
}

func TestATransactionOverTwoShardsIsErrCrossShard(t *testing.T) {
	first := "{tag0}"
	second := ""
	for index := 1; second == ""; index++ {
		candidate := fmt.Sprintf("{tag%d}", index)
		if shardctrl.ShardOf([]byte(candidate)) != shardctrl.ShardOf([]byte(first)) {
			second = candidate
		}
	}
	err := dial(t).Update(context.Background(), func(txn *Txn) error {
		if err := txn.Put(first+"key", []byte("v")); err != nil {
			return err
		}
		return txn.Put(second+"key", []byte("v"))
	})
	if !errors.Is(err, ErrCrossShard) {
		t.Fatalf("a transaction over %s and %s = %v, want ErrCrossShard", first, second, err)
	}
}

func TestUpdateRetriesWhenItsSnapshotGrewTooOld(t *testing.T) {
	calls := 0
	err := dial(t).Update(context.Background(), func(txn *Txn) error {
		calls++
		if calls == 1 {
			return ErrSnapshotTooOld
		}
		return txn.Put("{old}key", []byte("v"))
	})
	if err != nil || calls != 2 {
		t.Fatalf("Update = %v after %d calls, want success on the second: a fresh snapshot fixes it", err, calls)
	}
}

func TestCallsAfterCloseAreRefused(t *testing.T) {
	client, err := Dial(testAddresses)
	if err != nil {
		t.Fatal(err)
	}
	client.Close()
	if _, err := client.Get(context.Background(), "key"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v, want ErrClosed", err)
	}
	if err := client.Update(context.Background(), func(txn *Txn) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Update after Close = %v, want ErrClosed", err)
	}
}

func TestAnUnreachableClusterIsErrNoLeader(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	client, err := Dial(address)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Get(context.Background(), "key"); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("Get from an address nobody listens on = %v, want ErrNoLeader", err)
	}
}
