package kvraft

import (
	"encoding/binary"
	"errors"
)

const (
	feedKeyBase  = 0x8000
	feedKeySize  = shardPrefixSize + timestampSize
	eventWrite   = 1
	eventTxn     = 2
	writeValue   = 1
	writeDeleted = 2
)

var errBadEvent = errors.New("kvraft: malformed change event")

type storedEvent struct {
	Txn    bool
	Writes []TxnWrite
}

func feedKey(shard int, timestamp uint64) []byte {
	key := binary.BigEndian.AppendUint16(make([]byte, 0, feedKeySize), uint16(feedKeyBase+shard))
	return binary.BigEndian.AppendUint64(key, timestamp)
}

func feedRange(shard int) (start, end []byte) {
	return binary.BigEndian.AppendUint16(nil, uint16(feedKeyBase+shard)), binary.BigEndian.AppendUint16(nil, uint16(feedKeyBase+shard+1))
}

func parseFeedKey(key []byte) (shard int, timestamp uint64, err error) {
	if len(key) != feedKeySize {
		return 0, 0, errBadEvent
	}
	prefix := int(binary.BigEndian.Uint16(key))
	if prefix < feedKeyBase {
		return 0, 0, errBadEvent
	}
	return prefix - feedKeyBase, binary.BigEndian.Uint64(key[shardPrefixSize:]), nil
}

func encodeEvent(txn bool, writes []TxnWrite) []byte {
	encoded := []byte{eventWrite}
	if txn {
		encoded[0] = eventTxn
	}
	for _, write := range writes {
		encoded = binary.AppendUvarint(encoded, uint64(len(write.Key)))
		encoded = append(encoded, write.Key...)
		if write.Delete {
			encoded = append(encoded, writeDeleted)
			continue
		}
		encoded = append(encoded, writeValue)
		encoded = binary.AppendUvarint(encoded, uint64(len(write.Value)))
		encoded = append(encoded, write.Value...)
	}
	return encoded
}

func readBytes(encoded []byte) (field, rest []byte, err error) {
	length, size := binary.Uvarint(encoded)
	if size <= 0 || uint64(len(encoded)-size) < length {
		return nil, nil, errBadEvent
	}
	end := size + int(length)
	return encoded[size:end], encoded[end:], nil
}

func decodeEvent(encoded []byte) (storedEvent, error) {
	if len(encoded) < 2 || (encoded[0] != eventWrite && encoded[0] != eventTxn) {
		return storedEvent{}, errBadEvent
	}
	event := storedEvent{Txn: encoded[0] == eventTxn}
	rest := encoded[1:]
	for len(rest) > 0 {
		var write TxnWrite
		var err error
		if write.Key, rest, err = readBytes(rest); err != nil || len(rest) == 0 {
			return storedEvent{}, errBadEvent
		}
		kind := rest[0]
		rest = rest[1:]
		switch kind {
		case writeDeleted:
			write.Delete = true
		case writeValue:
			if write.Value, rest, err = readBytes(rest); err != nil {
				return storedEvent{}, err
			}
		default:
			return storedEvent{}, errBadEvent
		}
		event.Writes = append(event.Writes, write)
	}
	return event, nil
}
