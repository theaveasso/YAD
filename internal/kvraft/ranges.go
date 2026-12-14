package kvraft

import (
	"github.com/theaveasso/YAD/internal/wire"
)

const maxRangeCheckEvents = 4096

type KeyRange = wire.KeyRange

var PrefixRange = wire.PrefixRange

func (server *Server) rangeConflict(shard int, snapshot uint64, ranges []KeyRange) (string, error) {
	clock := server.state.Txn[shard].Clock
	if len(ranges) == 0 || snapshot >= clock {
		return "", nil
	}
	if clock-snapshot > maxRangeCheckEvents {
		return AbortValidationTooLong, nil
	}
	server.rangeChecks.Add(1)
	pairs, err := scanLimit(server.store, feedKey(shard, snapshot+1), feedKey(shard, clock+1), int(clock-snapshot))
	if err != nil {
		return "", err
	}
	server.rangeEventsScanned.Add(int64(len(pairs)))
	if uint64(len(pairs)) != clock-snapshot {
		return "", errFeedHole
	}
	for index, pair := range pairs {
		if _, timestamp, err := parseFeedKey(pair.Key); err != nil || timestamp != snapshot+1+uint64(index) {
			return "", errFeedHole
		}
		event, err := decodeEvent(pair.Value)
		if err != nil {
			return "", err
		}
		for _, write := range event.Writes {
			for _, keyRange := range ranges {
				if keyRange.Contains(write.Key) {
					return AbortReadRangeConflict, nil
				}
			}
		}
	}
	return "", nil
}
