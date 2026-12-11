package kvraft

import (
	"encoding/binary"
	"errors"
)

const (
	escapeByte      = 0x00
	escapedZero     = 0xFF
	terminatorByte  = 0x01
	shardPrefixSize = 2
	timestampSize   = 8
)

var errBadStorageKey = errors.New("kvraft: malformed storage key")

func storageKey(shard int, userKey []byte, timestamp uint64) []byte {
	encoded := make([]byte, 0, shardPrefixSize+len(userKey)+2+timestampSize)
	encoded = binary.BigEndian.AppendUint16(encoded, uint16(shard))
	for _, character := range userKey {
		if character == escapeByte {
			encoded = append(encoded, escapeByte, escapedZero)
			continue
		}
		encoded = append(encoded, character)
	}
	encoded = append(encoded, escapeByte, terminatorByte)
	return binary.BigEndian.AppendUint64(encoded, ^timestamp)
}

func shardRange(shard int) (start, end []byte) {
	return binary.BigEndian.AppendUint16(nil, uint16(shard)), binary.BigEndian.AppendUint16(nil, uint16(shard+1))
}

func parseStorageKey(encoded []byte) (shard int, userKey []byte, timestamp uint64, err error) {
	if len(encoded) < shardPrefixSize+2+timestampSize {
		return 0, nil, 0, errBadStorageKey
	}
	shard = int(binary.BigEndian.Uint16(encoded))
	rest := encoded[shardPrefixSize:]
	userKey = []byte{}
	for position := 0; position+1 < len(rest); position++ {
		if rest[position] != escapeByte {
			userKey = append(userKey, rest[position])
			continue
		}
		switch rest[position+1] {
		case escapedZero:
			userKey = append(userKey, escapeByte)
			position++
		case terminatorByte:
			tail := rest[position+2:]
			if len(tail) != timestampSize {
				return 0, nil, 0, errBadStorageKey
			}
			return shard, userKey, ^binary.BigEndian.Uint64(tail), nil
		default:
			return 0, nil, 0, errBadStorageKey
		}
	}
	return 0, nil, 0, errBadStorageKey
}
