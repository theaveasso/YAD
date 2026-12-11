package kvraft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/raft"
)

const (
	protocolRanges = 1
	protocolBackup = 2
)

const (
	maxFreeze         = 30 * time.Second
	freezeExpiryEvery = time.Second
	restoreClockShift = 40
)

var (
	ErrFrozen           = errors.New("kvraft: a backup has frozen this group for a moment; not applied, retry")
	ErrBackupNotEnabled = errors.New("kvraft: backups need every replica of this group at protocol 2")
	errNotFrozenFor     = errors.New("kvraft: this replica does not hold that backup's freeze")
)

func refusedWhileFrozen(operation string) bool {
	switch operation {
	case OperationGet, OperationBackupFreeze, OperationBackupThaw:
		return false
	}
	return true
}

func (state *groupState) freeze(command Command) error {
	if state.Protocol < protocolBackup {
		return ErrBackupNotEnabled
	}
	if state.Freezes == nil {
		state.Freezes = map[string]int64{}
	}
	state.Freezes[command.BackupID] = command.ProposedAt + int64(maxFreeze)
	return nil
}

func (state *groupState) thaw(command Command) {
	if command.BackupID != "" {
		delete(state.Freezes, command.BackupID)
		return
	}
	for id, deadline := range state.Freezes {
		if deadline <= command.ProposedAt {
			delete(state.Freezes, id)
		}
	}
}

// FreezeForBackup proposes a freeze and returns once this leader has applied it.
func (server *Server) FreezeForBackup(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("kvraft: a freeze needs a backup ID")
	}
	if server.IsLeader() && server.currentProtocol() < protocolBackup {
		return ErrBackupNotEnabled
	}
	_, err := server.submit(ctx, Command{Operation: OperationBackupFreeze, BackupID: id, ProposedAt: time.Now().UnixNano()})
	return err
}

// ThawAfterBackup proposes the end of a freeze and returns once this leader has applied it.
func (server *Server) ThawAfterBackup(ctx context.Context, id string) error {
	_, err := server.submit(ctx, Command{Operation: OperationBackupThaw, BackupID: id, ProposedAt: time.Now().UnixNano()})
	return err
}

func (server *Server) expiredFreeze(now time.Time) bool {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	for _, deadline := range server.state.Freezes {
		if deadline <= now.UnixNano() {
			return true
		}
	}
	return false
}

func (server *Server) runFreezeExpiry(stop <-chan struct{}) {
	ticker := time.NewTicker(freezeExpiryEvery)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		now := time.Now()
		if !server.IsLeader() || !server.expiredFreeze(now) {
			continue
		}
		encoded, err := encodeCommand(Command{Operation: OperationBackupThaw, ProposedAt: now.UnixNano()})
		if err != nil {
			panic(err)
		}
		server.node.Propose(encoded)
	}
}

// BackupCapture is a group's frozen state machine, ready to be stored in a backup.
type BackupCapture struct {
	Data      []byte
	RaftIndex int
	RaftTerm  int
	ConfigNum int
}

// CaptureBackup encodes this replica's state machine while it holds backup id's freeze; the copy holds no freezes.
func (server *Server) CaptureBackup(id string) (BackupCapture, error) {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	if _, held := server.state.Freezes[id]; !held || id == "" {
		return BackupCapture{}, errNotFrozenFor
	}
	captured := server.state
	captured.Freezes = nil
	data, err := encodeSnapshot(server.store, captured)
	if err != nil {
		return BackupCapture{}, err
	}
	term, _ := server.node.State()
	return BackupCapture{Data: data, RaftIndex: server.appliedIndex, RaftTerm: max(term, 1), ConfigNum: captured.Current.Num}, nil
}

// InspectSnapshot reads what a group snapshot says about shard ownership; it refuses a snapshot this binary could not run.
func InspectSnapshot(data []byte) (backup.GroupCut, error) {
	snapshot, err := decodeStoreSnapshot(data)
	if err != nil {
		return backup.GroupCut{}, err
	}
	if snapshot.State.Protocol > raft.ProtocolLevel {
		return backup.GroupCut{}, fmt.Errorf("kvraft: snapshot at protocol %d, this server speaks %d", snapshot.State.Protocol, raft.ProtocolLevel)
	}
	cut := backup.GroupCut{Config: snapshot.State.Current, Protocol: snapshot.State.Protocol}
	for shard, status := range snapshot.State.Status {
		cut.Status[shard] = status.String()
	}
	return cut, nil
}

// PrepareFullRestore turns a backed-up group snapshot into the one every replica of the restored group starts from: each shard's clock, watermark and feed floor jump to generation << 40, so no position of a lost timeline is ever valid again.
func PrepareFullRestore(data []byte, generation int) ([]byte, error) {
	if generation < 1 {
		return nil, fmt.Errorf("kvraft: restore generation %d, want at least 1", generation)
	}
	snapshot, err := decodeStoreSnapshot(data)
	if err != nil {
		return nil, err
	}
	base := uint64(generation) << restoreClockShift
	for shard := range snapshot.State.Txn {
		txnState := &snapshot.State.Txn[shard]
		if txnState.Clock >= base {
			return nil, fmt.Errorf("kvraft: shard %d's clock %d already reached generation %d's start %d", shard, txnState.Clock, generation, base)
		}
		txnState.Clock, txnState.Watermark, txnState.FeedFloor = base, base, base
		txnState.Holds = nil
	}
	snapshot.State.Freezes = nil
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(snapshot); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// SnapshotFormat is the storage format of this build's group snapshots.
const SnapshotFormat = storageFormat

// RestoreGenerationFloor is the lowest restore generation whose clock start lies above every clock in this group snapshot.
func RestoreGenerationFloor(data []byte) (int, error) {
	snapshot, err := decodeStoreSnapshot(data)
	if err != nil {
		return 0, err
	}
	var highest uint64
	for shard := range snapshot.State.Txn {
		highest = max(highest, snapshot.State.Txn[shard].Clock)
	}
	return int(highest>>restoreClockShift) + 1, nil
}
