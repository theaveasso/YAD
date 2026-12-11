package shardctrl

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/metrics"
)

const leaderHeader = "X-Leader-HTTP"

// Status is what GET /status on a controller replica returns.
type Status struct {
	ID        int    `json:"id"`
	Role      string `json:"role"`
	Term      int    `json:"term"`
	Leader    bool   `json:"leader"`
	LeaderID  int    `json:"leaderId"`
	ConfigNum int    `json:"configNum"`
}

type joinRequest struct {
	Group   int      `json:"group"`
	Servers []string `json:"servers"`
}

type leaveRequest struct {
	Groups []int `json:"groups"`
}

type moveRequest struct {
	Shard int `json:"shard"`
	Group int `json:"group"`
}

const readQueryTimeout = time.Second

// NewHTTPHandler serves the controller API: POST /ctrl/join, /ctrl/leave, /ctrl/move, GET /ctrl/query, /status, /metrics.
func NewHTTPHandler(server *Server, id int, peerHTTP map[int]string) http.Handler {
	mux := http.NewServeMux()

	writeError := func(response http.ResponseWriter, err error) {
		switch {
		case errors.Is(err, ErrNotLeader):
			if leaderID := server.node.LeaderID(); leaderID != id {
				if address, known := peerHTTP[leaderID]; known {
					response.Header().Set(leaderHeader, address)
				}
			}
			http.Error(response, err.Error(), http.StatusMisdirectedRequest)
		case errors.Is(err, ErrTimeout):
			http.Error(response, err.Error(), http.StatusServiceUnavailable)
		default:
			http.Error(response, err.Error(), http.StatusBadRequest)
		}
	}
	decode := func(response http.ResponseWriter, request *http.Request, into any) bool {
		if err := json.NewDecoder(request.Body).Decode(into); err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return false
		}
		return true
	}
	finish := func(response http.ResponseWriter, err error) {
		if err != nil {
			writeError(response, err)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	}

	mux.HandleFunc("POST /ctrl/join", func(response http.ResponseWriter, request *http.Request) {
		var body joinRequest
		if decode(response, request, &body) {
			finish(response, server.Join(request.Context(), body.Group, body.Servers))
		}
	})
	mux.HandleFunc("POST /ctrl/leave", func(response http.ResponseWriter, request *http.Request) {
		var body leaveRequest
		if decode(response, request, &body) {
			finish(response, server.Leave(request.Context(), body.Groups))
		}
	})
	mux.HandleFunc("POST /ctrl/move", func(response http.ResponseWriter, request *http.Request) {
		var body moveRequest
		if decode(response, request, &body) {
			finish(response, server.Move(request.Context(), body.Shard, body.Group))
		}
	})
	mux.HandleFunc("GET /ctrl/query", func(response http.ResponseWriter, request *http.Request) {
		num := -1
		if text := request.URL.Query().Get("num"); text != "" {
			parsed, err := strconv.Atoi(text)
			if err != nil {
				http.Error(response, err.Error(), http.StatusBadRequest)
				return
			}
			num = parsed
		}
		ctx, cancel := context.WithTimeout(request.Context(), readQueryTimeout)
		defer cancel()
		config, found, err := server.ReadQuery(ctx, num)
		if err != nil {
			http.Error(response, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if !found {
			http.Error(response, "no such config yet", http.StatusNotFound)
			return
		}
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(config)
	})
	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		latest, _ := server.Query(-1)
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(Status{ID: id, Role: "controller", Term: term, Leader: isLeader, LeaderID: server.node.LeaderID(), ConfigNum: latest.Num})
	})
	mux.HandleFunc("GET /metrics", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		commitIndex, lastApplied := server.node.Progress()
		latest, _ := server.Query(-1)
		labels := `group="controller"`
		response.Header().Set("Content-Type", "text/plain; version=0.0.4")
		metrics.WriteRaftGauges(response, labels, term, isLeader, commitIndex, lastApplied)
		metrics.WriteLabelledGauge(response, "yad_controller_config_number", "Newest shard config this controller replica has applied.", labels, float64(latest.Num))
	})
	return mux
}
