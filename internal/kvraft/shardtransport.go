package kvraft

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/gob"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

const (
	fetchShardPath      = "/internal/shards/fetch"
	deleteShardPath     = "/internal/shards/delete"
	InternalTokenHeader = "X-YAD-Internal-Token"
)

// ShardPayload is a shard as it moves between groups: its stored versions and its per-client and transaction state.
type ShardPayload struct {
	Pairs        []kv.KV
	LastSequence map[uint64]uint64
	TxnState     shardTxnState
}

const transferTimeoutPerServer = time.Second

// HTTPShardTransport fetches and deletes shards on another group's servers over HTTP.
type HTTPShardTransport struct {
	httpClient *http.Client
	token      string

	mu        sync.Mutex
	preferred map[string]int
}

func NewHTTPShardTransport(token string) *HTTPShardTransport {
	return &HTTPShardTransport{httpClient: &http.Client{Timeout: 5 * time.Second}, token: token, preferred: map[string]int{}}
}

func shardURL(server, path string, configNum, shard int) string {
	return "http://" + server + path + "?config=" + strconv.Itoa(configNum) + "&shard=" + strconv.Itoa(shard)
}

func (transport *HTTPShardTransport) serversInOrder(servers []string) (string, []string) {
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

func (transport *HTTPShardTransport) prefer(key string, servers []string, server string) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.preferred[key] = slices.Index(servers, server)
}

type transferAttempt func(ctx context.Context, server string) error

func (transport *HTTPShardTransport) tryEach(ctx context.Context, servers []string, attempt transferAttempt) error {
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

func (transport *HTTPShardTransport) post(ctx context.Context, url string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set(InternalTokenHeader, transport.token)
	return transport.httpClient.Do(request)
}

// FetchShard asks the servers in turn, each for at most a second, for the shard as it was frozen at configNum.
func (transport *HTTPShardTransport) FetchShard(ctx context.Context, servers []string, configNum, shard int) (ShardPayload, error) {
	var payload ShardPayload
	err := transport.tryEach(ctx, servers, func(ctx context.Context, server string) error {
		response, err := transport.post(ctx, shardURL(server, fetchShardPath, configNum, shard))
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("kvraft: fetch shard %d from %s: status %d", shard, server, response.StatusCode)
		}
		payload = ShardPayload{}
		return gob.NewDecoder(response.Body).Decode(&payload)
	})
	return payload, err
}

// DeleteShard asks the servers until their leader has committed the deletion.
func (transport *HTTPShardTransport) DeleteShard(ctx context.Context, servers []string, configNum, shard int) error {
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

func (server *Server) internalTokenValid(request *http.Request) bool {
	expected := server.options.InternalToken
	given := request.Header.Get(InternalTokenHeader)
	return expected != "" && subtle.ConstantTimeCompare([]byte(given), []byte(expected)) == 1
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
		if !server.internalTokenValid(request) {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
		configNum, shard, err := shardRequestNumbers(request)
		if err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		payload, err := server.shardForTransfer(configNum, shard)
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
		if !server.internalTokenValid(request) {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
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
