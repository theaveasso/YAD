package kvraft

import (
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	defaultVersionRetention = 30 * time.Second
	defaultVacuumEvery      = 5 * time.Second
)

type clockSample struct {
	at     time.Time
	clocks [shardctrl.NumShards]uint64
}

func (server *Server) shardClocks() (clocks, watermarks [shardctrl.NumShards]uint64, vacuuming bool) {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	for shard, txnState := range server.state.Txn {
		clocks[shard], watermarks[shard] = txnState.Clock, txnState.Watermark
		vacuuming = vacuuming || txnState.VacuumFrom != nil
	}
	return clocks, watermarks, vacuuming
}

func (server *Server) runVersionGC(stop <-chan struct{}) {
	retention, vacuumEvery := server.options.VersionRetention, server.options.VacuumEvery
	ticker := time.NewTicker(min(time.Second, retention/4, vacuumEvery))
	defer ticker.Stop()
	var samples []clockSample
	lastProposal := time.Now()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		clocks, watermarks, vacuuming := server.shardClocks()
		now := time.Now()
		samples = append(samples, clockSample{at: now, clocks: clocks})
		for len(samples) > 1 && now.Sub(samples[1].at) >= retention {
			samples = samples[1:]
		}
		if !server.IsLeader() {
			continue
		}
		if !vacuuming && now.Sub(lastProposal) < vacuumEvery || now.Sub(samples[0].at) < retention {
			continue
		}
		if proposal, worthIt := watermarkProposal(samples[0].clocks, watermarks); worthIt || vacuuming {
			server.proposeWatermarks(proposal)
			lastProposal = now
		}
	}
}

func watermarkProposal(oldClocks, watermarks [shardctrl.NumShards]uint64) ([shardctrl.NumShards]uint64, bool) {
	worthIt := false
	for shard := range oldClocks {
		if oldClocks[shard] > watermarks[shard] {
			worthIt = true
		}
	}
	return oldClocks, worthIt
}

func (server *Server) proposeWatermarks(watermarks [shardctrl.NumShards]uint64) {
	encoded, err := encodeCommand(Command{Operation: OperationAdvanceWatermark, Watermarks: watermarks, ProposedAt: time.Now().UnixNano()})
	if err != nil {
		panic(err)
	}
	server.node.Propose(encoded)
}
