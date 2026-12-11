package kvraft

import (
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	defaultChangeRetention = 2 * time.Minute
	feedTrimChunk          = 1024
)

func (server *Server) applyTrimFeed(command Command) {
	for shard, proposed := range command.FeedFloors {
		if !server.state.serves(shard) {
			continue
		}
		txnState := &server.state.Txn[shard]
		floor := min(proposed, txnState.Watermark, txnState.FeedFloor+feedTrimChunk)
		if floor <= txnState.FeedFloor {
			continue
		}
		keys := make([][]byte, 0, floor-txnState.FeedFloor)
		for position := txnState.FeedFloor + 1; position <= floor; position++ {
			keys = append(keys, feedKey(shard, position))
		}
		if err := writeAll(server.store, nil, keys); err != nil {
			panic(err)
		}
		txnState.FeedFloor = floor
	}
}

func (server *Server) feedPositions() (clocks, watermarks, floors [shardctrl.NumShards]uint64) {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	for shard, txnState := range server.state.Txn {
		clocks[shard], watermarks[shard], floors[shard] = txnState.Clock, txnState.Watermark, txnState.FeedFloor
	}
	return clocks, watermarks, floors
}

func feedTrimProposal(oldClocks, watermarks, floors [shardctrl.NumShards]uint64) (proposal [shardctrl.NumShards]uint64, worthIt bool) {
	for shard := range oldClocks {
		proposal[shard] = min(oldClocks[shard], watermarks[shard])
		if proposal[shard] > floors[shard] {
			worthIt = true
		}
	}
	return proposal, worthIt
}

func (server *Server) runFeedTrim(stop <-chan struct{}) {
	retention := server.options.ChangeRetention
	ticker := time.NewTicker(min(time.Second, retention/4))
	defer ticker.Stop()
	var samples []clockSample
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		if !server.IsLeader() {
			samples = nil
			continue
		}
		clocks, watermarks, floors := server.feedPositions()
		now := time.Now()
		samples = append(samples, clockSample{at: now, clocks: clocks})
		for len(samples) > 1 && now.Sub(samples[1].at) >= retention {
			samples = samples[1:]
		}
		if now.Sub(samples[0].at) < retention {
			continue
		}
		if proposal, worthIt := feedTrimProposal(samples[0].clocks, watermarks, floors); worthIt {
			encoded, err := encodeCommand(Command{Operation: OperationTrimFeed, FeedFloors: proposal})
			if err != nil {
				panic(err)
			}
			server.node.Propose(encoded)
		}
	}
}
