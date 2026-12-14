package kvhttp

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	fetchShardPath      = wire.FetchShardPath
	deleteShardPath     = wire.DeleteShardPath
	InternalTokenHeader = wire.InternalTokenHeader
)

const transferTimeoutPerServer = time.Second

// ShardTransport fetches and deletes shards on another group's servers over HTTP.
type ShardTransport struct {
	httpClient *http.Client
	token      string

	mu        sync.Mutex
	preferred map[string]int
}

func NewShardTransport(token string) *ShardTransport {
	return &ShardTransport{httpClient: &http.Client{Timeout: 5 * time.Second}, token: token, preferred: map[string]int{}}
}

func shardURL(server, path string, configNum, shard int) string {
	return "http://" + server + path + "?config=" + strconv.Itoa(configNum) + "&shard=" + strconv.Itoa(shard)
}

func (transport *ShardTransport) serversInOrder(servers []string) (string, []string) {
	key := strings.Join(servers, ",")
	transport.mu.Lock()
	start := transport.preferred[key]
	transport.mu.Unlock()
	ordered := make([]string, 0, len(servers))
	for offset := range servers {
		ordered = append(ordered, servers[(start+offset)%len(servers)])
	}
	return key, ordered
}

func (transport *ShardTransport) prefer(key string, servers []string, server string) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.preferred[key] = slices.Index(servers, server)
}

type transferAttempt func(ctx context.Context, server string) error

func (transport *ShardTransport) tryEach(ctx context.Context, servers []string, attempt transferAttempt) error {
	lastErr := errors.New("kvraft: no servers to ask")
	key, ordered := transport.serversInOrder(servers)
	for _, server := range ordered {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		serverCtx, cancel := context.WithTimeout(ctx, transferTimeoutPerServer)
		err := attempt(serverCtx, server)
		cancel()
		if err == nil {
			transport.prefer(key, servers, server)
			return nil
		}
		lastErr = err
	}
	return lastErr
}

func (transport *ShardTransport) post(ctx context.Context, url string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set(InternalTokenHeader, transport.token)
	return transport.httpClient.Do(request)
}

// FetchShard asks the servers in turn, each for at most a second, for the shard as it was frozen at configNum.
func (transport *ShardTransport) FetchShard(ctx context.Context, servers []string, configNum, shard int) (kvraft.ShardPayload, error) {
	var payload kvraft.ShardPayload
	err := transport.tryEach(ctx, servers, func(ctx context.Context, server string) error {
		response, err := transport.post(ctx, shardURL(server, fetchShardPath, configNum, shard))
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("kvraft: fetch shard %d from %s: status %d", shard, server, response.StatusCode)
		}
		payload = kvraft.ShardPayload{}
		return gob.NewDecoder(response.Body).Decode(&payload)
	})
	return payload, err
}

// DeleteShard asks the servers until their leader has committed the deletion.
func (transport *ShardTransport) DeleteShard(ctx context.Context, servers []string, configNum, shard int) error {
	return transport.tryEach(ctx, servers, func(ctx context.Context, server string) error {
		response, err := transport.post(ctx, shardURL(server, deleteShardPath, configNum, shard))
		if err != nil {
			return err
		}
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			return fmt.Errorf("kvraft: delete shard %d on %s: status %d", shard, server, response.StatusCode)
		}
		return nil
	})
}

func internalTokenValid(server *kvraft.Server, request *http.Request) bool {
	return server.InternalTokenValid(request.Header.Get(InternalTokenHeader))
}

func shardRequestNumbers(request *http.Request) (configNum, shard int, err error) {
	if configNum, err = strconv.Atoi(request.URL.Query().Get("config")); err != nil {
		return 0, 0, err
	}
	shard, err = strconv.Atoi(request.URL.Query().Get("shard"))
	if err == nil && (shard < 0 || shard >= shardctrl.NumShards) {
		err = fmt.Errorf("shard %d out of range", shard)
	}
	return configNum, shard, err
}

func registerShardHandlers(mux *http.ServeMux, server *kvraft.Server) {
	mux.HandleFunc("POST "+fetchShardPath, func(response http.ResponseWriter, request *http.Request) {
		if !internalTokenValid(server, request) {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
		configNum, shard, err := shardRequestNumbers(request)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		payload, err := server.ShardForTransfer(configNum, shard)
		if err != nil {
			http.Error(response, err.Error(), http.StatusConflict)
			return
		}
		var buffer bytes.Buffer
		if err := gob.NewEncoder(&buffer).Encode(payload); err != nil {
			http.Error(response, err.Error(), http.StatusInternalServerError)
			return
		}
		response.Write(buffer.Bytes())
	})
	mux.HandleFunc("POST "+deleteShardPath, func(response http.ResponseWriter, request *http.Request) {
		if !internalTokenValid(server, request) {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
		configNum, shard, err := shardRequestNumbers(request)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		_, err = server.Submit(request.Context(), kvraft.Command{Operation: kvraft.OperationDeleteShard, ConfigNum: configNum, Shard: shard})
		switch {
		case err == nil:
			response.WriteHeader(http.StatusNoContent)
		case errors.Is(err, kvraft.ErrNotLeader):
			http.Error(response, err.Error(), http.StatusMisdirectedRequest)
		default:
			http.Error(response, err.Error(), http.StatusConflict)
		}
	})
}
