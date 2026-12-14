package kvraft

import (
	"crypto/subtle"
	"io"
	"strconv"

	"github.com/theaveasso/YAD/internal/metrics"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

// GroupView is one consistent picture of this replica and its group, as a transport reports it.
type GroupView struct {
	Term        int
	Leader      bool
	LeaderID    int
	Group       int
	ConfigNum   int
	Shards      []int
	Protocol    int
	Moving      map[int]string
	Frozen      int
	Incarnation string
}

// View is what this replica knows about its group right now.
func (server *Server) View() GroupView {
	term, isLeader := server.node.State()
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	view := GroupView{Term: term, Leader: isLeader, LeaderID: server.node.LeaderID(), Group: server.options.Group, ConfigNum: server.state.Current.Num, Shards: []int{}, Protocol: server.state.Protocol, Frozen: len(server.state.Freezes), Incarnation: server.options.Incarnation}
	for shard, shardState := range server.state.Status {
		if server.state.serves(shard) {
			view.Shards = append(view.Shards, shard)
		}
		if shardState != shardServing && shardState != shardAbsent {
			if view.Moving == nil {
				view.Moving = map[int]string{}
			}
			view.Moving[shard] = shardState.String()
		}
	}
	return view
}

// LeaderID is the replica this one believes leads its group.
func (server *Server) LeaderID() int { return server.node.LeaderID() }

// Group is the replica group this server belongs to.
func (server *Server) Group() int { return server.options.Group }

// Controller is where shard configurations come from; nil when one group owns every shard.
func (server *Server) Controller() ConfigSource { return server.options.Controller }

// ConfigNumber is the shard configuration this replica has applied.
func (server *Server) ConfigNumber() int {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Current.Num
}

// CurrentConfig is a copy of the shard configuration this replica has applied.
func (server *Server) CurrentConfig() shardctrl.Config {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Current.Clone()
}

// ReadsLocally reports whether a follower may answer command itself: only a test-only unsafe mode allows it.
func (server *Server) ReadsLocally(command Command) bool {
	return server.options.unsafeLocalReads && command.Operation == OperationGet
}

// InternalTokenValid reports whether token is the secret groups share to move shards and take backups.
func (server *Server) InternalTokenValid(token string) bool {
	expected := server.options.InternalToken
	return expected != "" && subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1
}

// WriteMetrics writes this replica's Raft, shard, transaction, change-feed and read metrics in Prometheus text format.
func (server *Server) WriteMetrics(writer io.Writer, groupLabel string) {
	term, isLeader := server.node.State()
	commitIndex, lastApplied := server.node.Progress()
	metrics.WriteRaftGauges(writer, groupLabel, term, isLeader, commitIndex, lastApplied)
	server.writeShardMetrics(writer, groupLabel)
	metrics.WriteCounterHeader(writer, "yad_txn_range_checks_total", "Serializable commits whose scanned ranges this replica checked against the change feed.")
	metrics.WriteSample(writer, "yad_txn_range_checks_total", groupLabel, float64(server.rangeChecks.Load()))
	metrics.WriteCounterHeader(writer, "yad_txn_range_events_scanned_total", "Change-feed events this replica read to check scanned ranges at commit.")
	metrics.WriteSample(writer, "yad_txn_range_events_scanned_total", groupLabel, float64(server.rangeEventsScanned.Load()))
	metrics.WriteCounterHeader(writer, "yad_mvcc_versions_vacuumed_total", "Old versions this node deleted below the watermark.")
	metrics.WriteSample(writer, "yad_mvcc_versions_vacuumed_total", groupLabel, float64(server.versionsVacuumed.Load()))
	server.writeFeedMetrics(writer, groupLabel)
	server.writeReadMetrics(writer, groupLabel)
}

// WriteExtraMetrics writes the metrics of whatever the server was started with, such as the snapshot uploader.
func (server *Server) WriteExtraMetrics(writer io.Writer) {
	if server.options.ExtraMetrics != nil {
		server.options.ExtraMetrics(writer)
	}
}

func (server *Server) writeShardMetrics(writer io.Writer, groupLabel string) {
	server.stateMu.RLock()
	state := server.state
	server.stateMu.RUnlock()

	metrics.WriteLabelledGauge(writer, "yad_shard_config_number", "Shard config this node has applied.", groupLabel, float64(state.Current.Num))
	metrics.WriteGaugeHeader(writer, "yad_shard_serving", "1 if this node's group serves the shard.")
	for shard := range state.Status {
		serving := 0.0
		if state.serves(shard) {
			serving = 1
		}
		metrics.WriteSample(writer, "yad_shard_serving", groupLabel+`,shard="`+strconv.Itoa(shard)+`"`, serving)
	}
	metrics.WriteGaugeHeader(writer, "yad_shards", "Shards of this group by migration status.")
	for status := shardServing; status <= shardConfirming; status++ {
		metrics.WriteSample(writer, "yad_shards", groupLabel+`,status="`+status.String()+`"`, float64(len(state.shardsWith(status))))
	}
	metrics.WriteCounterHeader(writer, "yad_shards_installed_total", "Shards this node installed from another group.")
	metrics.WriteSample(writer, "yad_shards_installed_total", groupLabel, float64(server.shardsInstalled.Load()))
}
