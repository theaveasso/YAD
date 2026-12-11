package kvraft

import (
	"encoding/json"
	"net/url"
	"strconv"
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

func commitCommand(command Command, body []byte) (Command, error) {
	var request commitRequest
	if err := json.Unmarshal(body, &request); err != nil {
		return command, err
	}
	command.Shard, command.Snapshot, command.Isolation = request.Shard, request.Snapshot, request.Isolation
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
