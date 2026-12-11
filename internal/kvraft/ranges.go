package kvraft

import (
	"bytes"
)

const maxRangeCheckEvents = 4096

// KeyRange is the user keys from Start up to, not including, End; both inside one {tag}, so in one shard.
type KeyRange struct {
	Start []byte `json:"start"`
	End   []byte `json:"end"`
}

// PrefixRange is every key that starts with prefix.
func PrefixRange(prefix []byte) KeyRange {
	return KeyRange{Start: bytes.Clone(prefix), End: prefixEnd(prefix)}
}

func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for len(end) > 0 && end[len(end)-1] == 0xFF {
		end = end[:len(end)-1]
	}
	if len(end) == 0 {
		return nil
	}
	end[len(end)-1]++
	return end
}

func leadingTag(key []byte) []byte {
	if len(key) == 0 || key[0] != '{' {
		return nil
	}
	closing := bytes.IndexByte(key, '}')
	if closing <= 1 {
		return nil
	}
	return key[:closing+1]
}

func (keyRange KeyRange) valid() bool {
	tag := leadingTag(keyRange.Start)
	if tag == nil || bytes.Compare(keyRange.Start, keyRange.End) >= 0 {
		return false
	}
	return bytes.Compare(keyRange.End, prefixEnd(tag)) <= 0
}

func (keyRange KeyRange) contains(key []byte) bool {
	return bytes.Compare(key, keyRange.Start) >= 0 && bytes.Compare(key, keyRange.End) < 0
}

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
				if keyRange.contains(write.Key) {
					return AbortReadRangeConflict, nil
				}
			}
		}
	}
	return "", nil
}
