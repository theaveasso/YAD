package main

import (
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/txnworkload"
)

type finishingTxn struct{ *kvraft.RemoteTxn }

func (txn finishingTxn) Finish() (bool, string, error) {
	outcome, err := txn.Commit()
	return outcome.Committed, outcome.Reason, err
}

func beginWith(store *kvraft.RemoteStore) txnworkload.BeginWith {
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
	tag := "ward-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	for _, serializable := range []bool{false, true} {
		name := "snapshot isolation"
		if serializable {
			name = "serializable"
		}
		fmt.Fprintf(output, "== %s ==\n", name)
		result, err := txnworkload.RunWriteSkew(begin, tag+"-"+strconv.FormatBool(serializable), serializable)
		if err != nil {
			return err
		}
		for _, step := range result.Steps {
			fmt.Fprintln(output, "  "+step)
		}
	}
	return nil
}
