package kvraft

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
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
}

const (
	ClientIDHeader = "X-Client-Id"
	SequenceHeader = "X-Sequence"
)

func commandFromRequest(request *http.Request, operation string, value []byte) Command {
	clientID, _ := strconv.ParseUint(request.Header.Get(ClientIDHeader), 10, 64)
	sequence, _ := strconv.ParseUint(request.Header.Get(SequenceHeader), 10, 64)
	return Command{Operation: operation, Key: []byte(request.PathValue("key")), Value: value, ClientID: clientID, Sequence: sequence}
}

func errorAnswer(err error) answer {
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return answer{status: http.StatusNotFound, text: err.Error(), outcome: "not_found"}
	case errors.Is(err, kv.ErrEmptyKey):
		return answer{status: http.StatusBadRequest, text: err.Error(), outcome: "bad_request"}
	default:
		return answer{status: http.StatusInternalServerError, text: err.Error(), outcome: "error"}
	}
}

var latencyBoundsSeconds = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}

var operationNames = []string{OperationGet, OperationPut, OperationDelete}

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
		latencies[operation].Observe(time.Since(started))
		requestCounts.Add(groupLabel + `,operation="` + operation + `",outcome="` + outcome + `"`)
	}

	serve := func(response http.ResponseWriter, request *http.Request, operation string, value []byte) {
		started := time.Now()
		command := commandFromRequest(request, operation, value)
		if request.Header.Get(ForwardedHeader) != "" {
			writeAnswer(response, server.executeLocally(request.Context(), command, id, peerHTTP))
			return
		}
		result := routes.route(request.Context(), forwarderFor(request, value), command)
		writeAnswer(response, result)
		record(operation, started, result.outcome)
	}

	mux.HandleFunc("GET /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationGet, nil)
	})
	mux.HandleFunc("PUT /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		value, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			if request.Header.Get(ForwardedHeader) == "" {
				record(OperationPut, time.Now(), "bad_request")
			}
			return
		}
		serve(response, request, OperationPut, value)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, OperationDelete, nil)
	})
	registerShardHandlers(mux, server)

	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		server.stateMu.RLock()
		status := Status{ID: id, Term: term, Leader: isLeader, LeaderID: server.node.LeaderID(), Group: server.options.Group, ConfigNum: server.state.Current.Num, Shards: []int{}}
		for shard := range server.state.Status {
			if server.state.serves(shard) {
				status.Shards = append(status.Shards, shard)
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
		metrics.WriteHistogramHeader(response, "yad_request_duration_seconds", "Client request latency by operation.")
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
