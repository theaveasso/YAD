package kvraft

import (
	"bytes"
)

func (server *Server) applyAdvanceWatermark(command Command) {
	for shard, watermark := range command.Watermarks {
		txnState := &server.state.Txn[shard]
		if !server.state.serves(shard) || watermark <= txnState.Watermark {
			continue
		}
		txnState.Watermark = min(watermark, txnState.Clock)
		removed, err := server.vacuumShard(shard, txnState.Watermark)
		if err != nil {
			panic(err)
		}
		server.versionsVacuumed.Add(int64(removed))
	}
}

func (server *Server) vacuumShard(shard int, watermark uint64) (int, error) {
	start, end := shardRange(shard)
	pairs, err := server.store.Scan(start, end)
	if err != nil {
		return 0, err
	}
	var garbage [][]byte
	var currentKey []byte
	keptOneAtOrBelow := false
	for _, pair := range pairs {
		_, userKey, commitTs, err := parseStorageKey(pair.Key)
		if err != nil {
			return 0, err
		}
		if !bytes.Equal(userKey, currentKey) {
			currentKey, keptOneAtOrBelow = userKey, false
		}
		if commitTs > watermark {
			continue
		}
		if keptOneAtOrBelow {
			garbage = append(garbage, pair.Key)
			continue
		}
		keptOneAtOrBelow = true
		if _, tombstone := decodeVersion(pair.Value); tombstone {
			garbage = append(garbage, pair.Key)
		}
	}
	return len(garbage), writeAll(server.store, nil, garbage)
}
