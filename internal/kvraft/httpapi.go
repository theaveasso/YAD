package kvraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/metrics"
)

const (
	LeaderHeader    = "X-Leader-HTTP"
	ForwardedHeader = "X-YAD-Forwarded"
)

var forwardClient = &http.Client{Timeout: 5 * time.Second}

func forwardToLeader(response http.ResponseWriter, request *http.Request, body []byte, leaderAddress string) bool {
	if request.Header.Get(ForwardedHeader) != "" {
		return false
	}

	forwarded, err := http.NewRequestWithContext(request.Context(), request.Method, "http://"+leaderAddress+request.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return false
	}
	forwarded.Header.Set(ClientIDHeader, request.Header.Get(ClientIDHeader))
	forwarded.Header.Set(SequenceHeader, request.Header.Get(SequenceHeader))
	forwarded.Header.Set(ForwardedHeader, "1")

	answer, err := forwardClient.Do(forwarded)
	if err != nil {
		http.Error(response, err.Error(), http.StatusServiceUnavailable)
		return true
	}
	defer answer.Body.Close()

	response.WriteHeader(answer.StatusCode)
	io.Copy(response, answer.Body)
	return true
}

type Status struct {
	ID       int  `json:"id"`
	Term     int  `json:"term"`
	Leader   bool `json:"leader"`
	LeaderID int  `json:"leaderId"`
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

var latencyBoundsSeconds = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}

var operationNames = []string{OperationGet, OperationPut, OperationDelete}

func NewHTTPHandler(server *Server, id int, peerHTTP map[int]string) http.Handler {
	mux := http.NewServeMux()

	requestCounts := metrics.NewCounterVec()
	latencies := map[string]*metrics.LatencyHistogram{}
	for _, operation := range operationNames {
		latencies[operation] = metrics.NewLatencyHistogram(latencyBoundsSeconds...)
	}
	record := func(operation string, started time.Time, outcome string) {
		latencies[operation].Observe(time.Since(started))
		requestCounts.Add(`operation="` + operation + `",outcome="` + outcome + `"`)
	}

	writeError := func(response http.ResponseWriter, request *http.Request, body []byte, err error) string {
		switch {
		case errors.Is(err, ErrNotLeader):
			leaderID := server.node.LeaderID()
			address, known := peerHTTP[leaderID]
			if known && leaderID != id && forwardToLeader(response, request, body, address) {
				return "forwarded"
			}
			if known {
				response.Header().Set(LeaderHeader, address)
			}
			http.Error(response, err.Error(), http.StatusMisdirectedRequest)
			return "not_leader"
		case errors.Is(err, kv.ErrNotFound):
			http.Error(response, err.Error(), http.StatusNotFound)
			return "not_found"
		case errors.Is(err, kv.ErrEmptyKey):
			http.Error(response, err.Error(), http.StatusBadRequest)
			return "bad_request"
		case errors.Is(err, ErrTimeout):
			http.Error(response, err.Error(), http.StatusServiceUnavailable)
			return "timeout"
		default:
			http.Error(response, err.Error(), http.StatusInternalServerError)
			return "error"
		}
	}

	mux.HandleFunc("GET /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		started := time.Now()
		value, err := server.Execute(request.Context(), commandFromRequest(request, OperationGet, nil))
		if err != nil {
			record(OperationGet, started, writeError(response, request, nil, err))
			return
		}
		response.Write(value)
		record(OperationGet, started, "ok")
	})

	mux.HandleFunc("PUT /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		value, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		started := time.Now()
		if _, err := server.Execute(request.Context(), commandFromRequest(request, OperationPut, value)); err != nil {
			record(OperationPut, started, writeError(response, request, value, err))
			return
		}
		response.WriteHeader(http.StatusNoContent)
		record(OperationPut, started, "ok")
	})

	mux.HandleFunc("DELETE /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		started := time.Now()
		if _, err := server.Execute(request.Context(), commandFromRequest(request, OperationDelete, nil)); err != nil {
			record(OperationDelete, started, writeError(response, request, nil, err))
			return
		}
		response.WriteHeader(http.StatusNoContent)
		record(OperationDelete, started, "ok")
	})

	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(Status{ID: id, Term: term, Leader: isLeader, LeaderID: server.node.LeaderID()})
	})

	mux.HandleFunc("GET /metrics", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		commitIndex, lastApplied := server.node.Progress()
		leaderValue := 0.0
		if isLeader {
			leaderValue = 1
		}
		response.Header().Set("Content-Type", "text/plain; version=0.0.4")
		metrics.WriteGauge(response, "yad_raft_term", "Current Raft term of this node.", float64(term))
		metrics.WriteGauge(response, "yad_raft_is_leader", "1 if this node is the leader, otherwise 0.", leaderValue)
		metrics.WriteGauge(response, "yad_raft_commit_index", "Highest log index known to be committed.", float64(commitIndex))
		metrics.WriteGauge(response, "yad_raft_last_applied", "Highest log index applied to the store.", float64(lastApplied))
		requestCounts.WritePrometheus(response, "yad_requests_total", "Client requests by operation and outcome.")
		metrics.WriteHistogramHeader(response, "yad_request_duration_seconds", "Client request latency by operation.")
		for _, operation := range operationNames {
			latencies[operation].WritePrometheus(response, "yad_request_duration_seconds", `operation="`+operation+`"`)
		}
		if server.options.ExtraMetrics != nil {
			server.options.ExtraMetrics(response)
		}
	})

	return mux
}
