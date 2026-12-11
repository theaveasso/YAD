package kvraft

import (
	"encoding/base64"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const maxConsumerNameLength = 64

var errBadFeedRequest = errors.New("kvraft: a change-feed request needs a shard 0..11, numeric after/at/limit/wait, a consumer name of letters, digits, '-', '_' or '.', and (to hold a snapshot) an X-Client-Id")

func validConsumerName(name string) bool {
	if len(name) > maxConsumerNameLength {
		return false
	}
	for _, character := range name {
		letterOrDigit := character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9'
		if !letterOrDigit && character != '-' && character != '_' && character != '.' {
			return false
		}
	}
	return true
}

func uintParameter(query url.Values, name string, fallback uint64) (uint64, error) {
	if !query.Has(name) {
		return fallback, nil
	}
	return strconv.ParseUint(query.Get(name), 10, 64)
}

func feedCommand(command Command, shardText string, query url.Values) (Command, error) {
	shard, err := strconv.Atoi(shardText)
	if err != nil || shard < 0 || shard >= shardctrl.NumShards || !validConsumerName(query.Get("consumer")) {
		return command, errBadFeedRequest
	}
	command.Shard, command.Consumer = shard, query.Get("consumer")
	limit, limitErr := uintParameter(query, "limit", maxChangesPerRead)
	command.Limit = int(min(limit, maxChangesPerRead))
	var afterErr, atErr, waitErr error
	switch command.Operation {
	case OperationChangesSnapshot:
		command.Key, afterErr = base64.RawURLEncoding.DecodeString(query.Get("after"))
		command.Snapshot, atErr = uintParameter(query, "at", latestPosition)
	case OperationHoldSnapshot:
		command.Snapshot, atErr = uintParameter(query, "at", latestPosition)
		command.Release = query.Get("release") == "1"
	default:
		command.After, afterErr = uintParameter(query, "after", 0)
		waitMilliseconds, err := uintParameter(query, "wait", uint64(maxChangesWait/time.Millisecond))
		command.Wait, waitErr = time.Duration(min(waitMilliseconds, uint64(maxChangesWait/time.Millisecond)))*time.Millisecond, err
	}
	if limitErr != nil || afterErr != nil || atErr != nil || waitErr != nil {
		return command, errBadFeedRequest
	}
	return command, nil
}

func commandShard(command Command) int {
	switch command.Operation {
	case OperationChanges, OperationChangesSnapshot, OperationHoldSnapshot, OperationTxnScan:
		return command.Shard
	}
	return shardctrl.ShardOf(command.Key)
}
