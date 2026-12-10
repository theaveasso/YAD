package kvraft

import (
	"bytes"
	"encoding/gob"
)

const (
	OperationPut    = "put"
	OperationDelete = "delete"
	OperationGet    = "get"
)

type Command struct {
	Operation string
	Key       []byte
	Value     []byte
	RequestID uint64
	ClientID  uint64
	Sequence  uint64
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
