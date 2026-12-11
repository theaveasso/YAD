package kvraft

import (
	"bytes"
	"encoding/gob"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	OperationPut    = "put"
	OperationDelete = "delete"
	OperationGet    = "get"

	OperationReconfigure    = "reconfigure"
	OperationInstallShard   = "install-shard"
	OperationDeleteShard    = "delete-shard"
	OperationShardConfirmed = "shard-confirmed"
)

type Command struct {
	Operation string
	Key       []byte
	Value     []byte
	RequestID uint64
	ClientID  uint64
	Sequence  uint64

	Config       shardctrl.Config
	ConfigNum    int
	Shard        int
	Pairs        []kv.KV
	LastSequence map[uint64]uint64
	TxnState     shardTxnState
}

func encodeCommand(command Command) ([]byte, error) {
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(command); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func decodeCommand(data []byte) (Command, error) {
	var command Command
	err := gob.NewDecoder(bytes.NewReader(data)).Decode(&command)
	return command, err
}
