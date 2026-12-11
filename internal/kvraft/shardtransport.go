package kvraft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

const (
	fetchShardPath  = "/internal/shards/fetch"
	deleteShardPath = "/internal/shards/delete"
)

type shardPayload struct {
	Pairs        []kv.KV
	LastSequence map[uint64]uint64
}

// HTTPShardTransport fetches and deletes shards on another group's servers over HTTP.
type HTTPShardTransport struct {
	httpClient *http.Client
}

func NewHTTPShardTransport() *HTTPShardTransport {
	return &HTTPShardTransport{httpClient: &http.Client{Timeout: 5 * time.Second}}
}

func shardURL(server, path string, configNum, shard int) string {
	return "http://" + server + path + "?config=" + strconv.Itoa(configNum) + "&shard=" + strconv.Itoa(shard)
}

func (transport *HTTPShardTransport) post(ctx context.Context, url string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	return transport.httpClient.Do(request)
}

// FetchShard asks each server in turn for the shard as it was frozen at configNum.
func (transport *HTTPShardTransport) FetchShard(ctx context.Context, servers []string, configNum, shard int) ([]kv.KV, map[uint64]uint64, error) {
	lastErr := errors.New("kvraft: no servers to fetch from")
	for _, server := range servers {
		response, err := transport.post(ctx, shardURL(server, fetchShardPath, configNum, shard))
		if err != nil {
			lastErr = err
			continue
		}
		var payload shardPayload
		if response.StatusCode == http.StatusOK {
			err = gob.NewDecoder(response.Body).Decode(&payload)
		} else {
			err = fmt.Errorf("kvraft: fetch shard %d from %s: status %d", shard, server, response.StatusCode)
		}
		response.Body.Close()
		if err == nil {
			return payload.Pairs, payload.LastSequence, nil
		}
		lastErr = err
	}
	return nil, nil, lastErr
}

// DeleteShard asks the servers until their leader has committed the deletion.
func (transport *HTTPShardTransport) DeleteShard(ctx context.Context, servers []string, configNum, shard int) error {
	lastErr := errors.New("kvraft: no servers to delete from")
	for _, server := range servers {
		response, err := transport.post(ctx, shardURL(server, deleteShardPath, configNum, shard))
		if err != nil {
			lastErr = err
			continue
		}
		response.Body.Close()
		if response.StatusCode == http.StatusNoContent {
			return nil
		}
		lastErr = fmt.Errorf("kvraft: delete shard %d on %s: status %d", shard, server, response.StatusCode)
	}
	return lastErr
}

func shardRequestNumbers(request *http.Request) (configNum, shard int, err error) {
	if configNum, err = strconv.Atoi(request.URL.Query().Get("config")); err != nil {
		return 0, 0, err
	}
	shard, err = strconv.Atoi(request.URL.Query().Get("shard"))
	if err == nil && (shard < 0 || shard >= len(groupState{}.Status)) {
		err = fmt.Errorf("shard %d out of range", shard)
	}
	return configNum, shard, err
}

func registerShardHandlers(mux *http.ServeMux, server *Server) {
	mux.HandleFunc("POST "+fetchShardPath, func(response http.ResponseWriter, request *http.Request) {
		configNum, shard, err := shardRequestNumbers(request)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		pairs, lastSequence, err := server.shardForTransfer(configNum, shard)
		if err != nil {
			http.Error(response, err.Error(), http.StatusConflict)
			return
		}
		var buffer bytes.Buffer
		if err := gob.NewEncoder(&buffer).Encode(shardPayload{Pairs: pairs, LastSequence: lastSequence}); err != nil {
			http.Error(response, err.Error(), http.StatusInternalServerError)
			return
		}
		response.Write(buffer.Bytes())
	})
	mux.HandleFunc("POST "+deleteShardPath, func(response http.ResponseWriter, request *http.Request) {
		configNum, shard, err := shardRequestNumbers(request)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		_, err = server.submit(request.Context(), Command{Operation: OperationDeleteShard, ConfigNum: configNum, Shard: shard})
		switch {
		case err == nil:
			response.WriteHeader(http.StatusNoContent)
		case errors.Is(err, ErrNotLeader):
			http.Error(response, err.Error(), http.StatusMisdirectedRequest)
		default:
			http.Error(response, err.Error(), http.StatusConflict)
		}
	})
}
