package kvraft

import (
	"github.com/theaveasso/YAD/internal/kvclient"
	"testing"

	"github.com/theaveasso/YAD/internal/txnworkload"
)

func beginOn(store *kvclient.RemoteStore) txnworkload.BeginWith {
	return func(key []byte, serializable bool) (txnworkload.Txn, error) {
		isolation := IsolationSnapshot
		if serializable {
			isolation = IsolationSerializable
		}
		txn, err := store.Begin(key, isolation)
		if err != nil {
			return nil, err
		}
		return bankTxn{txn}, nil
	}
}

func TestPhantomDependsOnIsolation(t *testing.T) {
	cases := []struct {
		name         string
		options      ServerOptions
		serializable bool
		wantBookings int
	}{
		{"snapshot isolation", ServerOptions{}, false, 2},
		{"serializable, point reads only (M8)", ServerOptions{skipRangeValidation: true}, true, 2},
		{"serializable", ServerOptions{}, true, 1},
	}
	for _, testCase := range cases {
		cluster := newHTTPClusterWith(t, testCase.options)
		store := remoteStoreFor(cluster, cluster.followerID())
		result, err := txnworkload.RunPhantom(beginOn(store), "rooms", testCase.serializable)
		if err != nil {
			t.Fatalf("%s: %v", testCase.name, err)
		}
		for _, step := range result.Steps {
			t.Logf("%s: %s", testCase.name, step)
		}
		if result.Bookings != testCase.wantBookings || !result.AliceCommitted {
			t.Fatalf("%s: %d bookings (alice committed %v), want %d", testCase.name, result.Bookings, result.AliceCommitted, testCase.wantBookings)
		}
		if testCase.wantBookings == 1 && result.BobAbortReason != AbortReadRangeConflict {
			t.Fatalf("%s: bob aborted with %q, want %s", testCase.name, result.BobAbortReason, AbortReadRangeConflict)
		}
		store.Close()
	}
}
