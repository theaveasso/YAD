package kvraft

import (
	"encoding/json"
	"github.com/theaveasso/YAD/internal/wire"
	"net/url"
	"strconv"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const txnCommitted = "committed"

func snapshotGetCommand(command Command, query url.Values) (Command, error) {
	var err error
	command.Operation = OperationSnapshotGet
	if command.Shard, err = strconv.Atoi(query.Get("shard")); err != nil {
		return command, err
	}
	command.Snapshot, err = strconv.ParseUint(query.Get("snapshot"), 10, 64)
	return command, err
}

func txnScanCommand(command Command, query url.Values) (Command, error) {
	command, err := snapshotGetCommand(command, query)
	if err != nil {
		return command, err
	}
	if command.Shard < 0 || command.Shard >= shardctrl.NumShards {
		return command, ErrBadRange
	}
	command.Operation = OperationTxnScan
	command.Key, command.End = []byte(query.Get("start")), []byte(query.Get("end"))
	limit, err := uintParameter(query, "limit", maxChangesPerRead)
	command.Limit = int(min(limit, maxChangesPerRead))
	return command, err
}

func commitCommand(command Command, body []byte) (Command, error) {
	var request wire.CommitRequest
	if err := json.Unmarshal(body, &request); err != nil {
		return command, err
	}
	command.Shard, command.Snapshot, command.Isolation = request.Shard, request.Snapshot, request.Isolation
	command.ReadRanges = request.Ranges
	for _, key := range request.Reads {
		command.Reads = append(command.Reads, []byte(key))
	}
	for _, write := range request.Writes {
		command.Writes = append(command.Writes, TxnWrite{Key: []byte(write.Key), Value: []byte(write.Value), Delete: write.Delete})
	}
	command.Key = routingKey(command)
	return command, nil
}

func txnOutcomeOf(body []byte) string {
	var outcome CommitOutcome
	if json.Unmarshal(body, &outcome) != nil {
		return ""
	}
	if outcome.Committed {
		return txnCommitted
	}
	return outcome.Reason
}
