package kvraft

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/theaveasso/YAD/internal/kv"
)

const LeaderHeader = "X-Leader-HTTP"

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

func NewHTTPHandler(server *Server, id int, peerHTTP map[int]string) http.Handler {
	mux := http.NewServeMux()

	writeError := func(response http.ResponseWriter, err error) {
		switch {
		case errors.Is(err, ErrNotLeader):
			if address, known := peerHTTP[server.node.LeaderID()]; known {
				response.Header().Set(LeaderHeader, address)
			}
			http.Error(response, err.Error(), http.StatusMisdirectedRequest)
		case errors.Is(err, kv.ErrNotFound):
			http.Error(response, err.Error(), http.StatusNotFound)
		case errors.Is(err, kv.ErrEmptyKey):
			http.Error(response, err.Error(), http.StatusBadRequest)
		case errors.Is(err, ErrTimeout):
			http.Error(response, err.Error(), http.StatusServiceUnavailable)
		default:
			http.Error(response, err.Error(), http.StatusInternalServerError)
		}
	}

	mux.HandleFunc("GET /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		value, err := server.Execute(request.Context(), commandFromRequest(request, OperationGet, nil))
		if err != nil {
			writeError(response, err)
			return
		}
		response.Write(value)
	})

	mux.HandleFunc("PUT /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		value, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		if _, err := server.Execute(request.Context(), commandFromRequest(request, OperationPut, value)); err != nil {
			writeError(response, err)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("DELETE /kv/{key}", func(response http.ResponseWriter, request *http.Request) {
		if _, err := server.Execute(request.Context(), commandFromRequest(request, OperationDelete, nil)); err != nil {
			writeError(response, err)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /status", func(response http.ResponseWriter, request *http.Request) {
		term, isLeader := server.node.State()
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(Status{ID: id, Term: term, Leader: isLeader, LeaderID: server.node.LeaderID()})
	})

	return mux
}
