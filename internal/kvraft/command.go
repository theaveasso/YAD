package kvraft

import (
	"bytes"
	"encoding/gob"
	"time"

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

	OperationBegin            = "begin"
	OperationSnapshotGet      = "snapshot-get"
	OperationCommit           = "commit"
	OperationAdvanceWatermark = "advance-watermark"
	OperationTxnScan          = "txn-scan"
	OperationRaiseProtocol    = "raise-protocol"

	OperationChanges         = "changes"
	OperationChangesSnapshot = "changes-snapshot"
	OperationTrimFeed        = "trim-feed"
	OperationHoldSnapshot    = "hold-snapshot"

	OperationBackupFreeze = "backup-freeze"
	OperationBackupThaw   = "backup-thaw"
)

type Command struct {
	Operation string
	Key       []byte
	End       []byte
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

	Snapshot   uint64
	Isolation  Isolation
	Reads      [][]byte
	ReadRanges []KeyRange
	Writes     []TxnWrite
	Watermarks [shardctrl.NumShards]uint64

	After      uint64
	Limit      int
	Wait       time.Duration
	Consumer   string
	ProposedAt int64
	Release    bool
	FeedFloors [shardctrl.NumShards]uint64

	Read     string
	Protocol int

	BackupID string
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
