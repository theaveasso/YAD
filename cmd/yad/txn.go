package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/theaveasso/YAD/internal/kv"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
)

type shellTxn interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	ScanPrefix(prefix []byte, limit int) ([]kv.KV, error)
	Commit() (kvraft.CommitOutcome, error)
	Snapshot() kvraft.BeginResult
}

type beginFunc func(key []byte, isolation kvraft.Isolation) (shellTxn, error)

func remoteBegin(store *kvclient.RemoteStore) beginFunc {
	return func(key []byte, isolation kvraft.Isolation) (shellTxn, error) {
		return store.Begin(key, isolation)
	}
}

type txnSession struct {
	begin beginFunc
	open  shellTxn
}

func (session *txnSession) handles(command string) bool {
	switch command {
	case "begin", "commit", "abort":
		return true
	case "get", "put", "del", "scan":
		return session.open != nil
	}
	return false
}

func (session *txnSession) run(command string, args []string) (string, error) {
	switch {
	case command == "begin" && session.begin == nil:
		return "", fmt.Errorf("transactions need --engine remote")
	case command == "begin" && session.open != nil:
		return "", fmt.Errorf("a transaction is already open: commit or abort it first")
	case command == "begin" && (len(args) == 1 || len(args) == 2 && args[1] == string(kvraft.IsolationSerializable)):
		isolation := kvraft.IsolationSnapshot
		if len(args) == 2 {
			isolation = kvraft.IsolationSerializable
		}
		txn, err := session.begin([]byte(args[0]), isolation)
		if err != nil {
			return "", err
		}
		session.open = txn
		return fmt.Sprintf("BEGIN %s: shard %d, snapshot %d", isolation, txn.Snapshot().Shard, txn.Snapshot().Snapshot), nil
	case (command == "commit" || command == "abort") && session.open == nil:
		return "", fmt.Errorf("no transaction is open")
	case command == "abort":
		session.open = nil
		return "ABORTED by you; nothing was sent", nil
	case command == "commit":
		outcome, err := session.open.Commit()
		session.open = nil
		if err != nil {
			return "", fmt.Errorf("commit outcome unknown: %w", err)
		}
		if !outcome.Committed {
			return "ABORTED: " + outcome.Reason, nil
		}
		return fmt.Sprintf("COMMITTED at %d", outcome.CommitTs), nil
	case command == "get" && len(args) == 1:
		value, err := session.open.Get([]byte(args[0]))
		return string(value), err
	case command == "put" && len(args) == 2:
		return "buffered", session.open.Put([]byte(args[0]), []byte(args[1]))
	case command == "del" && len(args) == 1:
		return "buffered", session.open.Delete([]byte(args[0]))
	case command == "scan" && (len(args) == 1 || len(args) == 2):
		limit := 0
		if len(args) == 2 {
			parsed, err := strconv.Atoi(args[1])
			if err != nil {
				return "", errUsage
			}
			limit = parsed
		}
		pairs, err := session.open.ScanPrefix([]byte(args[0]), limit)
		var lines strings.Builder
		for _, pair := range pairs {
			fmt.Fprintf(&lines, "%s = %s\n", pair.Key, pair.Value)
		}
		fmt.Fprintf(&lines, "%d keys", len(pairs))
		return lines.String(), err
	}
	return "", errUsage
}
