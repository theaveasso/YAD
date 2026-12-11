package kvraft

import (
	"bytes"
)

func (server *Server) applyAdvanceWatermark(command Command) {
	for shard, watermark := range command.Watermarks {
		txnState := &server.state.Txn[shard]
		if !server.state.serves(shard) {
			continue
		}
		txnState.expireHolds(command.ProposedAt)
		if limit := min(watermark, txnState.Clock, txnState.lowestHold()); limit > txnState.Watermark {
			txnState.Watermark = limit
		} else if txnState.VacuumFrom == nil {
			continue
		}
		removed, err := server.vacuumNextChunk(shard)
		if err != nil {
			panic(err)
		}
		server.versionsVacuumed.Add(int64(removed))
	}
}

func (server *Server) vacuumNextChunk(shard int) (int, error) {
	txnState := &server.state.Txn[shard]
	start, end := shardRange(shard)
	var currentKey []byte
	keptOneAtOrBelow := false
	if txnState.VacuumFrom != nil {
		_, resumeKey, _, err := parseStorageKey(txnState.VacuumFrom)
		if err != nil {
			return 0, err
		}
		start = append(bytes.Clone(txnState.VacuumFrom), 0x00)
		currentKey, keptOneAtOrBelow = resumeKey, txnState.VacuumKept
	}
	pairs, err := scanLimit(server.store, start, end, vacuumChunk)
	if err != nil {
		return 0, err
	}
	var garbage [][]byte
	for _, pair := range pairs {
		_, userKey, commitTs, err := parseStorageKey(pair.Key)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(userKey, currentKey) {
			currentKey, keptOneAtOrBelow = userKey, false
		}
		if commitTs > txnState.Watermark {
			continue
		}
		if keptOneAtOrBelow {
			garbage = append(garbage, pair.Key)
			continue
		}
		keptOneAtOrBelow = true
		_, tombstone, err := decodeVersion(pair.Value)
		if err != nil {
			return 0, err
		}
		if tombstone {
			garbage = append(garbage, pair.Key)
		}
	}
	txnState.VacuumFrom, txnState.VacuumKept = nil, false
	if len(pairs) == vacuumChunk {
		txnState.VacuumFrom, txnState.VacuumKept = bytes.Clone(pairs[len(pairs)-1].Key), keptOneAtOrBelow
	}
	return len(garbage), writeAll(server.store, nil, garbage)
}
