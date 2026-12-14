package kvraft

import (
	"encoding/json"
	"errors"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/metrics"
)

type Status struct {
	ID        int   `json:"id"`
	Term      int   `json:"term"`
	Leader    bool  `json:"leader"`
	LeaderID  int   `json:"leaderId"`
	Group     int   `json:"group"`
	ConfigNum int   `json:"configNum"`
	Shards    []int `json:"shards"`
	Protocol  int   `json:"protocol"`
	// Moving maps each shard in the middle of a move to its status (pulling, handoff, confirming).
	Moving      map[int]string `json:"moving,omitempty"`
	Frozen      int            `json:"frozen,omitempty"`
	Incarnation string         `json:"incarnation,omitempty"`
}

const (
	ClientIDHeader = wire.ClientIDHeader
	SequenceHeader = wire.SequenceHeader
)

func commandFromRequest(request *http.Request, operation string, body []byte) (Command, error) {
	clientID, _ := strconv.ParseUint(request.Header.Get(ClientIDHeader), 10, 64)
	sequence, _ := strconv.ParseUint(request.Header.Get(SequenceHeader), 10, 64)
	command := Command{Operation: operation, Key: []byte(request.PathValue("key")), ClientID: clientID, Sequence: sequence}
	query := request.URL.Query()
	command.Read = query.Get("read")
	if !validReadMode(command.Read) {
		return command, errBadReadMode
	}
	switch {
	case operation == OperationPut:
		command.Value = body
	case operation == OperationGet && query.Has("snapshot"):
		return snapshotGetCommand(command, query)
	case operation == OperationBegin:
		command.Key = []byte(query.Get("key"))
	case operation == OperationTxnScan:
		return txnScanCommand(command, query)
	case operation == OperationCommit:
		return commitCommand(command, body)
	case operation == OperationChanges, operation == OperationChangesSnapshot, operation == OperationHoldSnapshot:
		return feedCommand(command, request.PathValue("shard"), query)
	}
	return command, nil
}

func errorAnswer(err error) answer {
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return answer{status: http.StatusNotFound, text: err.Error(), outcome: "not_found"}
	case errors.Is(err, kv.ErrEmptyKey), errors.Is(err, ErrCrossShard), errors.Is(err, ErrBadCommit), errors.Is(err, ErrBadRange), errors.Is(err, ErrIsolationTooWeak), errors.Is(err, errBadFeedRequest), errors.Is(err, errBadReadMode):
		return answer{status: http.StatusBadRequest, text: err.Error(), outcome: "bad_request"}
	case errors.Is(err, ErrSnapshotTooOld):
		return answer{status: http.StatusGone, text: err.Error(), outcome: "snapshot_too_old"}
	case errors.Is(err, ErrFeedTrimmed):
		return answer{status: http.StatusGone, text: err.Error(), outcome: "feed_trimmed"}
	default:
		return answer{status: http.StatusInternalServerError, text: err.Error(), outcome: "error"}
	}
}

var latencyBoundsSeconds = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}

var operationNames = []string{OperationGet, OperationPut, OperationDelete, OperationBegin, OperationCommit, OperationTxnScan}

// NewHTTPHandler serves /kv/<key> (routed to the group that owns the key), /status, /metrics and the shard transfer endpoints.
func NewHTTPHandler(server *Server, id int, peerHTTP map[int]string) http.Handler {
	mux := http.NewServeMux()
	routes := newRouter(server, id, peerHTTP)
	groupLabel := `group="` + strconv.Itoa(server.options.Group) + `"`

	requestCounts := metrics.NewCounterVec()
	latencies := map[string]*metrics.LatencyHistogram{}
	for _, operation := range operationNames {
		latencies[operation] = metrics.NewLatencyHistogram(latencyBoundsSeconds...)
	}
	record := func(operation string, started time.Time, outcome string) {
		if histogram, timed := latencies[operation]; timed {
			histogram.Observe(time.Since(started))
		}
		requestCounts.Add(groupLabel + `,operation="` + operation + `",outcome="` + outcome + `"`)
	}

	var txnCommits atomic.Int64
	txnAborts := metrics.NewCounterVec()
	recordTxn := func(outcome string) {
		switch outcome {
		case "":
		case txnCommitted:
			txnCommits.Add(1)
		default:
			txnAborts.Add(groupLabel + `,reason="` + outcome + `"`)
		}
	}

	serve := func(response http.ResponseWriter, request *http.Request, operation string, body []byte) {
		started := time.Now()
		forwarded := request.Header.Get(ForwardedHeader) != ""
		command, err := commandFromRequest(request, operation, body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			if !forwarded {
				record(operation, started, "bad_request")
			}
			return
		}
		if forwarded {
			writeAnswer(response, server.executeLocally(request.Context(), command, id, peerHTTP))
			return
		}
		result := routes.route(request.Context(), forwarderFor(request, body), command)
		writeAnswer(response, result)
		record(operation, started, result.outcome)
		recordTxn(result.txnOutcome)
	}

	mux.HandleFunc("GET /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationGet, nil)
	})
	serveWithBody := func(operation string) http.HandlerFunc {
		return func(response http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				http.Error(response, err.Error(), http.StatusBadRequest)
				if request.Header.Get(ForwardedHeader) == "" {
					record(operation, time.Now(), "bad_request")
				}
				return
			}
			serve(response, request, operation, body)
		}
	}
	mux.HandleFunc("PUT /kv/{key}", serveWithBody(OperationPut))
	mux.HandleFunc("POST /txn/begin", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationBegin, nil)
	})
	mux.HandleFunc("GET /txn/scan", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationTxnScan, nil)
	})
	mux.HandleFunc("POST /txn/commit", serveWithBody(OperationCommit))
	mux.HandleFunc("POST /txn/commit-ranged", serveWithBody(OperationCommit))
	mux.HandleFunc("DELETE /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationDelete, nil)
	})
	mux.HandleFunc("GET /changes/{shard}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationChanges, nil)
	})
	mux.HandleFunc("GET /changes/{shard}/snapshot", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationChangesSnapshot, nil)
	})
	mux.HandleFunc("POST /changes/{shard}/hold", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationHoldSnapshot, nil)
	})
	registerShardHandlers(mux, server)
	registerBackupHandlers(mux, server, id, peerHTTP)

	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		server.stateMu.RLock()
		status := Status{ID: id, Term: term, Leader: isLeader, LeaderID: server.node.LeaderID(), Group: server.options.Group, ConfigNum: server.state.Current.Num, Shards: []int{}, Protocol: server.state.Protocol}
		status.Frozen, status.Incarnation = len(server.state.Freezes), server.options.Incarnation
		for shard, shardState := range server.state.Status {
			if server.state.serves(shard) {
				status.Shards = append(status.Shards, shard)
			}
			if shardState != shardServing && shardState != shardAbsent {
				if status.Moving == nil {
					status.Moving = map[int]string{}
				}
				status.Moving[shard] = shardState.String()
			}
		}
		server.stateMu.RUnlock()
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(status)
	})

	mux.HandleFunc("GET /metrics", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		commitIndex, lastApplied := server.node.Progress()
		response.Header().Set("Content-Type", "text/plain; version=0.0.4")
		metrics.WriteRaftGauges(response, groupLabel, term, isLeader, commitIndex, lastApplied)
		server.writeShardMetrics(response, groupLabel)
		requestCounts.WritePrometheus(response, "yad_requests_total", "Client requests by operation and outcome, counted on the node the client called.")
		metrics.WriteCounterHeader(response, "yad_txn_commits_total", "Transactions committed, counted on the node the client called.")
		metrics.WriteSample(response, "yad_txn_commits_total", groupLabel, float64(txnCommits.Load()))
		txnAborts.WritePrometheus(response, "yad_txn_aborts_total", "Transactions aborted by reason, counted on the node the client called.")
		metrics.WriteCounterHeader(response, "yad_txn_range_checks_total", "Serializable commits whose scanned ranges this replica checked against the change feed.")
		metrics.WriteSample(response, "yad_txn_range_checks_total", groupLabel, float64(server.rangeChecks.Load()))
		metrics.WriteCounterHeader(response, "yad_txn_range_events_scanned_total", "Change-feed events this replica read to check scanned ranges at commit.")
		metrics.WriteSample(response, "yad_txn_range_events_scanned_total", groupLabel, float64(server.rangeEventsScanned.Load()))
		metrics.WriteCounterHeader(response, "yad_mvcc_versions_vacuumed_total", "Old versions this node deleted below the watermark.")
		metrics.WriteSample(response, "yad_mvcc_versions_vacuumed_total", groupLabel, float64(server.versionsVacuumed.Load()))
		server.writeFeedMetrics(response, groupLabel)
		server.writeReadMetrics(response, groupLabel)
		metrics.WriteHistogramHeader(response, "yad_request_duration_seconds", "Client request latency by operation; change-feed long-polls are not timed.")
		for _, operation := range operationNames {
			latencies[operation].WritePrometheus(response, "yad_request_duration_seconds", groupLabel+`,operation="`+operation+`"`)
		}
		if server.options.ExtraMetrics != nil {
			server.options.ExtraMetrics(response)
		}
	})

	return mux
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
