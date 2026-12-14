package main

import (
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

type finishingTxn struct{ *kvclient.RemoteTxn }

func (txn finishingTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

func beginWith(store *kvclient.RemoteStore) txnworkload.BeginWith {
	return func(key []byte, serializable bool) (txnworkload.Txn, error) {
		isolation := kvraft.IsolationSnapshot
		if serializable {
			isolation = kvraft.IsolationSerializable
		}
		txn, err := store.Begin(key, isolation)
		if err != nil {
			return nil, err
		}
		return finishingTxn{txn}, nil
	}
}

func runWriteSkewDemo(begin txnworkload.BeginWith, output io.Writer) error {
	return runAtBothLevels("ward", output, func(tag string, serializable bool) ([]string, error) {
		result, err := txnworkload.RunWriteSkew(begin, tag, serializable)
		return result.Steps, err
	})
}

func runPhantomDemo(begin txnworkload.BeginWith, output io.Writer) error {
	return runAtBothLevels("rooms", output, func(tag string, serializable bool) ([]string, error) {
		result, err := txnworkload.RunPhantom(begin, tag, serializable)
		return result.Steps, err
	})
}

func runAtBothLevels(tagPrefix string, output io.Writer, run func(tag string, serializable bool) ([]string, error)) error {
	tag := tagPrefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	for _, serializable := range []bool{false, true} {
		name := "snapshot isolation"
		if serializable {
			name = "serializable"
		}
		fmt.Fprintf(output, "== %s ==\n", name)
		steps, err := run(tag+"-"+strconv.FormatBool(serializable), serializable)
		if err != nil {
			return err
		}
		for _, step := range steps {
			fmt.Fprintln(output, "  "+step)
		}
	}
	return nil
}
