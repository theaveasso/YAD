package kvhttp

import (
	"encoding/json"
	"errors"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/metrics"
)

type Status = wire.Status

const (
	ClientIDHeader = wire.ClientIDHeader
	SequenceHeader = wire.SequenceHeader
)

func commandFromRequest(request *http.Request, operation string, body []byte) (kvraft.Command, error) {
	clientID, _ := strconv.ParseUint(request.Header.Get(ClientIDHeader), 10, 64)
	sequence, _ := strconv.ParseUint(request.Header.Get(SequenceHeader), 10, 64)
	command := kvraft.Command{Operation: operation, Key: []byte(request.PathValue("key")), ClientID: clientID, Sequence: sequence}
	query := request.URL.Query()
	command.Read = query.Get("read")
	if !kvraft.ValidReadMode(command.Read) {
		return command, wire.ErrBadReadMode
	}
	switch {
	case operation == kvraft.OperationPut:
		command.Value = body
	case operation == kvraft.OperationGet && query.Has("snapshot"):
		return snapshotGetCommand(command, query)
	case operation == kvraft.OperationBegin:
		command.Key = []byte(query.Get("key"))
	case operation == kvraft.OperationTxnScan:
		return txnScanCommand(command, query)
	case operation == kvraft.OperationCommit:
		return commitCommand(command, body)
	case operation == kvraft.OperationChanges, operation == kvraft.OperationChangesSnapshot, operation == kvraft.OperationHoldSnapshot:
		return feedCommand(command, request.PathValue("shard"), query)
	}
	return command, nil
}

func errorAnswer(err error) answer {
	switch {
	case errors.Is(err, kv.ErrNotFound):
		return answer{status: http.StatusNotFound, text: err.Error(), outcome: "not_found"}
	case errors.Is(err, kv.ErrEmptyKey), errors.Is(err, kvraft.ErrCrossShard), errors.Is(err, kvraft.ErrBadCommit), errors.Is(err, kvraft.ErrBadRange), errors.Is(err, kvraft.ErrIsolationTooWeak), errors.Is(err, errBadFeedRequest), errors.Is(err, wire.ErrBadReadMode):
		return answer{status: http.StatusBadRequest, text: err.Error(), outcome: "bad_request"}
	case errors.Is(err, kvraft.ErrSnapshotTooOld):
		return answer{status: http.StatusGone, text: err.Error(), outcome: "snapshot_too_old"}
	case errors.Is(err, kvraft.ErrFeedTrimmed):
		return answer{status: http.StatusGone, text: err.Error(), outcome: "feed_trimmed"}
	default:
		return answer{status: http.StatusInternalServerError, text: err.Error(), outcome: "error"}
	}
}

var operationNames = []string{kvraft.OperationGet, kvraft.OperationPut, kvraft.OperationDelete, kvraft.OperationBegin, kvraft.OperationCommit, kvraft.OperationTxnScan}

// NewHandler serves /kv/<key> (routed to the group that owns the key), /status, /metrics and the shard transfer endpoints.
func NewHandler(server *kvraft.Server, id int, peerHTTP map[int]string) http.Handler {
	mux := http.NewServeMux()
	routes := newRouter(server, id, peerHTTP)
	groupLabel := `group="` + strconv.Itoa(server.Group()) + `"`

	requestCounts := metrics.NewCounterVec()
	latencies := map[string]*metrics.LatencyHistogram{}
	for _, operation := range operationNames {
		latencies[operation] = metrics.NewLatencyHistogram(kvraft.LatencyBoundsSeconds...)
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
			writeAnswer(response, executeLocally(request.Context(), server, command, id, peerHTTP))
			return
		}
		result := routes.route(request.Context(), forwarderFor(request, body), command)
		writeAnswer(response, result)
		record(operation, started, result.outcome)
		recordTxn(result.txnOutcome)
	}

	mux.HandleFunc("GET /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationGet, nil)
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
	mux.HandleFunc("PUT /kv/{key}", serveWithBody(kvraft.OperationPut))
	mux.HandleFunc("POST /txn/begin", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationBegin, nil)
	})
	mux.HandleFunc("GET /txn/scan", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationTxnScan, nil)
	})
	mux.HandleFunc("POST /txn/commit", serveWithBody(kvraft.OperationCommit))
	mux.HandleFunc("POST /txn/commit-ranged", serveWithBody(kvraft.OperationCommit))
	mux.HandleFunc("DELETE /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationDelete, nil)
	})
	mux.HandleFunc("GET /changes/{shard}", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationChanges, nil)
	})
	mux.HandleFunc("GET /changes/{shard}/snapshot", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationChangesSnapshot, nil)
	})
	mux.HandleFunc("POST /changes/{shard}/hold", func(response http.ResponseWriter, request *http.Request) {
		serve(response, request, kvraft.OperationHoldSnapshot, nil)
	})
	registerShardHandlers(mux, server)
	registerBackupHandlers(mux, server, id, peerHTTP)

	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		view := server.View()
		status := Status{ID: id, Term: view.Term, Leader: view.Leader, LeaderID: view.LeaderID, Group: view.Group, ConfigNum: view.ConfigNum, Shards: view.Shards, Protocol: view.Protocol, Moving: view.Moving, Frozen: view.Frozen, Incarnation: view.Incarnation}
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(status)
	})

	mux.HandleFunc("GET /metrics", func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("Content-Type", "text/plain; version=0.0.4")
		server.WriteMetrics(response, groupLabel)
		requestCounts.WritePrometheus(response, "yad_requests_total", "Client requests by operation and outcome, counted on the node the client called.")
		metrics.WriteCounterHeader(response, "yad_txn_commits_total", "Transactions committed, counted on the node the client called.")
		metrics.WriteSample(response, "yad_txn_commits_total", groupLabel, float64(txnCommits.Load()))
		txnAborts.WritePrometheus(response, "yad_txn_aborts_total", "Transactions aborted by reason, counted on the node the client called.")
		metrics.WriteHistogramHeader(response, "yad_request_duration_seconds", "Client request latency by operation; change-feed long-polls are not timed.")
		for _, operation := range operationNames {
			latencies[operation].WritePrometheus(response, "yad_request_duration_seconds", groupLabel+`,operation="`+operation+`"`)
		}
		server.WriteExtraMetrics(response)
	})

	return mux
}
