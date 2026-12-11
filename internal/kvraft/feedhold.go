package kvraft

import (
	"encoding/json"
	"math"
)

// HoldResult is the position a resync reads at; the watermark stays at or below it while the hold lasts.
type HoldResult struct {
	Shard int    `json:"shard"`
	At    uint64 `json:"at"`
}

func (server *Server) applyHold(command Command) applyResult {
	result := applyResult{requestID: command.RequestID}
	shard := command.Shard
	if shard < 0 || shard >= len(server.state.Txn) || command.ClientID == 0 {
		result.err = errBadFeedRequest
		return result
	}
	if !server.state.serves(shard) {
		result.err = ErrWrongGroup
		return result
	}
	txnState := &server.state.Txn[shard]
	if command.Release {
		delete(txnState.Holds, command.ClientID)
		return result
	}
	at := command.Snapshot
	if at == latestPosition {
		at = txnState.Clock
	}
	switch {
	case at > txnState.Clock:
		result.err = ErrSnapshotAhead
		return result
	case at < txnState.Watermark:
		result.err = ErrSnapshotTooOld
		return result
	}
	if txnState.Holds == nil {
		txnState.Holds = map[uint64]snapshotHold{}
	}
	txnState.Holds[command.ClientID] = snapshotHold{At: at, Until: command.ProposedAt + int64(resyncHoldTTL)}
	result.value, result.err = json.Marshal(HoldResult{Shard: shard, At: at})
	return result
}

func (txnState *shardTxnState) expireHolds(now int64) {
	if now == 0 {
		return
	}
	for clientID, hold := range txnState.Holds {
		if hold.Until < now {
			delete(txnState.Holds, clientID)
		}
	}
}

func (txnState *shardTxnState) lowestHold() uint64 {
	lowest := uint64(math.MaxUint64)
	for _, hold := range txnState.Holds {
		lowest = min(lowest, hold.At)
	}
	return lowest
}
