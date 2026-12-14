package kvhttp

import (
	"encoding/json"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/wire"
	"net/url"
	"strconv"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const txnCommitted = "committed"

func snapshotGetCommand(command kvraft.Command, query url.Values) (kvraft.Command, error) {
	var err error
	command.Operation = kvraft.OperationSnapshotGet
	if command.Shard, err = strconv.Atoi(query.Get("shard")); err != nil {
		return command, err
	}
	command.Snapshot, err = strconv.ParseUint(query.Get("snapshot"), 10, 64)
	return command, err
}

func txnScanCommand(command kvraft.Command, query url.Values) (kvraft.Command, error) {
	command, err := snapshotGetCommand(command, query)
	if err != nil {
		return command, err
	}
	if command.Shard < 0 || command.Shard >= shardctrl.NumShards {
		return command, kvraft.ErrBadRange
	}
	command.Operation = kvraft.OperationTxnScan
	command.Key, command.End = []byte(query.Get("start")), []byte(query.Get("end"))
	limit, err := uintParameter(query, "limit", wire.MaxChangesPerRead)
	command.Limit = int(min(limit, wire.MaxChangesPerRead))
	return command, err
}

func commitCommand(command kvraft.Command, body []byte) (kvraft.Command, error) {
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
		command.Writes = append(command.Writes, kvraft.TxnWrite{Key: []byte(write.Key), Value: []byte(write.Value), Delete: write.Delete})
	}
	command.Key = kvraft.RoutingKey(command)
	return command, nil
}

func txnOutcomeOf(body []byte) string {
	var outcome kvraft.CommitOutcome
	if json.Unmarshal(body, &outcome) != nil {
		return ""
	}
	if outcome.Committed {
		return txnCommitted
	}
	return outcome.Reason
}
