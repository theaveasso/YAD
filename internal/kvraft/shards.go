package kvraft

import (
	"errors"
	"log"
	"maps"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

var (
	ErrWrongGroup       = errors.New("kvraft: this group does not serve that key's shard right now")
	errConfigNotReached = errors.New("kvraft: this group has not reached that config yet")
	errShardGone        = errors.New("kvraft: this group no longer holds that shard for that config")
)

type shardStatus int

const (
	shardAbsent shardStatus = iota
	shardServing
	shardPulling
	shardHandoff
	shardConfirming
)

var shardStatusNames = []string{"absent", "serving", "pulling", "handoff", "confirming"}

func (status shardStatus) String() string {
	return shardStatusNames[status]
}

type groupState struct {
	Current      shardctrl.Config
	Previous     shardctrl.Config
	Status       [shardctrl.NumShards]shardStatus
	LastSequence [shardctrl.NumShards]map[uint64]uint64
	Txn          [shardctrl.NumShards]shardTxnState
	Protocol     int
	Freezes      map[string]int64
}

func newGroupState() groupState {
	return groupState{Current: shardctrl.Config{Groups: map[int][]string{}}, Previous: shardctrl.Config{Groups: map[int][]string{}}}
}

func newStandaloneState() groupState {
	state := newGroupState()
	for shard := range state.Status {
		state.Status[shard] = shardServing
	}
	return state
}

func (state *groupState) serves(shard int) bool {
	return state.Status[shard] == shardServing || state.Status[shard] == shardConfirming
}

func (state *groupState) settled() bool {
	for _, status := range state.Status {
		if status != shardServing && status != shardAbsent {
			return false
		}
	}
	return true
}

func (state *groupState) shardsWith(status shardStatus) []int {
	var shards []int
	for shard, current := range state.Status {
		if current == status {
			shards = append(shards, shard)
		}
	}
	return shards
}

func (state *groupState) isDuplicate(shard int, command Command) bool {
	return command.ClientID != 0 && command.Sequence <= state.LastSequence[shard][command.ClientID]
}

func (state *groupState) remember(shard int, command Command) {
	if command.ClientID == 0 {
		return
	}
	if state.LastSequence[shard] == nil {
		state.LastSequence[shard] = map[uint64]uint64{}
	}
	state.LastSequence[shard][command.ClientID] = command.Sequence
}

func (state *groupState) reconfigure(next shardctrl.Config, gid int) bool {
	if next.Num != state.Current.Num+1 || !state.settled() {
		return false
	}
	for shard := range shardctrl.NumShards {
		wasMine := state.Current.Shards[shard] == gid
		isMine := next.Shards[shard] == gid
		switch {
		case isMine && !wasMine && state.Current.Shards[shard] == 0:
			state.Status[shard] = shardServing
		case isMine && !wasMine:
			state.Status[shard] = shardPulling
		case wasMine && !isMine:
			state.Status[shard] = shardHandoff
		}
	}
	state.Previous = state.Current
	state.Current = next.Clone()
	return true
}

func (server *Server) applyClientCommand(command Command) applyResult {
	result := applyResult{requestID: command.RequestID}
	shard := shardctrl.ShardOf(command.Key)
	state := &server.state
	if !state.serves(shard) {
		result.err = ErrWrongGroup
		return result
	}
	if command.Operation == OperationGet {
		result.value, result.err = server.newestValue(shard, command.Key)
		return result
	}
	if state.isDuplicate(shard, command) {
		return result
	}
	write := TxnWrite{Key: command.Key, Value: command.Value, Delete: command.Operation == OperationDelete}
	if _, err := server.writeVersions(shard, []TxnWrite{write}, false); err != nil {
		panic(err)
	}
	state.remember(shard, command)
	return result
}

func (server *Server) applyInstallShard(command Command) {
	state := &server.state
	if command.ConfigNum != state.Current.Num || state.Status[command.Shard] != shardPulling {
		return
	}
	started := time.Now()
	pairs := command.Pairs
	if server.options.dropMovedFeed {
		pairs = withoutFeed(pairs)
	}
	if err := writeAll(server.store, pairs, nil); err != nil {
		panic(err)
	}
	log.Printf("group %d: installed shard %d at config %d: %d keys in %v", server.options.Group, command.Shard, command.ConfigNum, len(command.Pairs), time.Since(started).Round(time.Millisecond))
	state.LastSequence[command.Shard] = maps.Clone(command.LastSequence)
	if server.options.dropMovedDuplicates {
		state.LastSequence[command.Shard] = nil
	}
	state.Txn[command.Shard] = command.TxnState.clone()
	if server.options.dropMovedTxnState {
		state.Txn[command.Shard] = shardTxnState{}
	}
	state.Status[command.Shard] = shardConfirming
	server.shardsInstalled.Add(1)
	server.signalFeed()
}

func (server *Server) applyDeleteShard(command Command) error {
	state := &server.state
	if command.ConfigNum > state.Current.Num {
		return errConfigNotReached
	}
	if command.ConfigNum < state.Current.Num || state.Status[command.Shard] != shardHandoff {
		return nil
	}
	pairs, err := server.shardPairs(command.Shard)
	if err != nil {
		panic(err)
	}
	keys := make([][]byte, 0, len(pairs))
	for _, pair := range pairs {
		keys = append(keys, pair.Key)
	}
	if err := writeAll(server.store, nil, keys); err != nil {
		panic(err)
	}
	state.LastSequence[command.Shard] = nil
	state.Txn[command.Shard] = shardTxnState{}
	state.Status[command.Shard] = shardAbsent
	return nil
}

func (server *Server) applyShardConfirmed(command Command) {
	state := &server.state
	if command.ConfigNum == state.Current.Num && state.Status[command.Shard] == shardConfirming {
		state.Status[command.Shard] = shardServing
	}
}

func (server *Server) applyCommand(command Command) applyResult {
	if len(server.state.Freezes) > 0 && refusedWhileFrozen(command.Operation) {
		return applyResult{requestID: command.RequestID, err: ErrFrozen}
	}
	switch command.Operation {
	case OperationBackupFreeze:
		return applyResult{requestID: command.RequestID, err: server.state.freeze(command)}
	case OperationBackupThaw:
		server.state.thaw(command)
	case OperationGet, OperationPut, OperationDelete:
		return server.applyClientCommand(command)
	case OperationReconfigure:
		server.state.reconfigure(command.Config, server.options.Group)
	case OperationInstallShard:
		server.applyInstallShard(command)
	case OperationDeleteShard:
		return applyResult{requestID: command.RequestID, err: server.applyDeleteShard(command)}
	case OperationShardConfirmed:
		server.applyShardConfirmed(command)
	case OperationBegin:
		return server.applyBegin(command)
	case OperationCommit:
		return server.applyCommit(command)
	case OperationAdvanceWatermark:
		server.applyAdvanceWatermark(command)
	case OperationTrimFeed:
		server.applyTrimFeed(command)
	case OperationHoldSnapshot:
		return server.applyHold(command)
	case OperationRaiseProtocol:
		server.state.Protocol = max(server.state.Protocol, min(command.Protocol, raft.ProtocolLevel))
	}
	return applyResult{requestID: command.RequestID}
}

// ShardForTransfer is shard's data and state for the group that takes it over in config configNum.
func (server *Server) ShardForTransfer(configNum, shard int) (ShardPayload, error) {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	state := &server.state
	if state.Current.Num < configNum {
		return ShardPayload{}, errConfigNotReached
	}
	if state.Current.Num > configNum || state.Status[shard] != shardHandoff {
		return ShardPayload{}, errShardGone
	}
	pairs, err := server.shardPairs(shard)
	if err != nil {
		return ShardPayload{}, err
	}
	txnState := state.Txn[shard].clone()
	txnState.FeedFloor = max(txnState.FeedFloor, txnState.Watermark)
	pairs = withoutFeedUpTo(appliedVersions(pairs, state.clocks()), txnState.FeedFloor)
	return ShardPayload{Pairs: pairs, LastSequence: maps.Clone(state.LastSequence[shard]), TxnState: txnState}, nil
}

func (server *Server) shardPairs(shard int) ([]kv.KV, error) {
	start, end := shardRange(shard)
	versions, err := server.store.Scan(start, end)
	if err != nil {
		return nil, err
	}
	feedStart, feedEnd := feedRange(shard)
	events, err := server.store.Scan(feedStart, feedEnd)
	return append(versions, events...), err
}

func withoutFeedUpTo(pairs []kv.KV, floor uint64) []kv.KV {
	kept := pairs[:0]
	for _, pair := range pairs {
		if _, timestamp, err := parseFeedKey(pair.Key); err == nil && timestamp <= floor {
			continue
		}
		kept = append(kept, pair)
	}
	return kept
}

func withoutFeed(pairs []kv.KV) []kv.KV {
	var kept []kv.KV
	for _, pair := range pairs {
		if _, _, err := parseFeedKey(pair.Key); err != nil {
			kept = append(kept, pair)
		}
	}
	return kept
}

type batchWriter interface {
	WriteBatch(puts []kv.KV, deletes [][]byte) error
}

func writeAll(store kv.Store, puts []kv.KV, deletes [][]byte) error {
	if batch, ok := store.(batchWriter); ok {
		return batch.WriteBatch(puts, deletes)
	}
	for _, pair := range puts {
		if err := store.Put(pair.Key, pair.Value); err != nil {
			return err
		}
	}
	for _, key := range deletes {
		if err := store.Delete(key); err != nil {
			return err
		}
	}
	return nil
}
