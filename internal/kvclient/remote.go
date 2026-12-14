package kvclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

var (
	ErrScanUnsupported = errors.New("kvraft: scan is not supported over the cluster yet")
	ErrNoLeader        = errors.New("kvraft: no leader answered")
)

type RemoteStore struct {
	// ReadMode is sent as read= with every GET: log, readindex, lease or follower (empty: the server's default, readindex).
	ReadMode string

	addresses     []string
	httpClient    *http.Client
	RetryFor      time.Duration
	ScanPage      int
	DropCutRanges bool

	clientID uint64
	sequence atomic.Uint64

	mu        sync.Mutex
	preferred string

	SnapshotPageSize  int
	SnapshotPageDelay time.Duration
}

func NewRemoteStore(addresses []string) *RemoteStore {
	return &RemoteStore{
		addresses:  addresses,
		httpClient: &http.Client{Timeout: 3 * time.Second},
		RetryFor:   5 * time.Second,
		preferred:  addresses[0],
		clientID:   rand.Uint64() | 1,
	}
}

func keyPath(key []byte) string {
	escaped := url.PathEscape(string(key))
	if strings.Trim(escaped, ".") == "" {
		escaped = strings.ReplaceAll(escaped, ".", "%2E")
	}
	return "/kv/" + escaped
}

func (store *RemoteStore) Get(key []byte) ([]byte, error) {
	return store.GetContext(context.Background(), key)
}

func (store *RemoteStore) Put(key, value []byte) error {
	return store.PutContext(context.Background(), key, value)
}

func (store *RemoteStore) Delete(key []byte) error {
	return store.DeleteContext(context.Background(), key)
}

// GetContext reads key; it gives up with ctx's error once ctx is done, also while it retries.
func (store *RemoteStore) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	return store.do(ctx, http.MethodGet, keyPath(key), nil)
}

// PutContext writes key; it gives up with ctx's error once ctx is done.
func (store *RemoteStore) PutContext(ctx context.Context, key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	_, err := store.do(ctx, http.MethodPut, keyPath(key), value)
	return err
}

// DeleteContext deletes key; it gives up with ctx's error once ctx is done.
func (store *RemoteStore) DeleteContext(ctx context.Context, key []byte) error {
	_, err := store.do(ctx, http.MethodDelete, keyPath(key), nil)
	return err
}

func (store *RemoteStore) Scan(start, end []byte) ([]kv.KV, error) {
	return nil, ErrScanUnsupported
}

func (store *RemoteStore) Close() error {
	store.httpClient.CloseIdleConnections()
	return nil
}

func (store *RemoteStore) target() string {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.preferred
}

func (store *RemoteStore) switchTo(address string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.preferred = address
}

func (store *RemoteStore) nextAfter(address string) string {
	for position, candidate := range store.addresses {
		if candidate == address {
			return store.addresses[(position+1)%len(store.addresses)]
		}
	}
	return store.addresses[0]
}

func withReadMode(path, mode string) string {
	if mode == "" {
		return path
	}
	if strings.Contains(path, "?") {
		return path + "&read=" + url.QueryEscape(mode)
	}
	return path + "?read=" + url.QueryEscape(mode)
}

func (store *RemoteStore) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	if method == http.MethodGet {
		path = withReadMode(path, store.ReadMode)
	}
	sequence := store.sequence.Add(1)
	deadline := time.Now().Add(store.RetryFor)
	var lastErr error
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		address := store.target()
		request, err := http.NewRequestWithContext(ctx, method, "http://"+address+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		request.Header.Set(wire.ClientIDHeader, strconv.FormatUint(store.clientID, 10))
		request.Header.Set(wire.SequenceHeader, strconv.FormatUint(sequence, 10))
		response, err := store.httpClient.Do(request)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			store.switchTo(store.nextAfter(address))
			waitBeforeRetry(ctx)
			continue
		}
		responseBody, _ := io.ReadAll(response.Body)
		response.Body.Close()

		switch response.StatusCode {
		case http.StatusOK:
			return responseBody, nil
		case http.StatusNoContent:
			return nil, nil
		case http.StatusNotFound:
			return nil, kv.ErrNotFound
		case http.StatusBadRequest:
			if strings.Contains(string(responseBody), wire.ErrBadReadMode.Error()) {
				return nil, wire.ErrBadReadMode
			}
			if strings.Contains(string(responseBody), wire.ErrBadFeedRequest.Error()) {
				return nil, wire.ErrBadFeedRequest
			}
			if strings.Contains(string(responseBody), wire.ErrCrossShard.Error()) {
				return nil, wire.ErrCrossShard
			}
			if strings.Contains(string(responseBody), wire.ErrBadRange.Error()) {
				return nil, wire.ErrBadRange
			}
			if strings.Contains(string(responseBody), wire.ErrIsolationTooWeak.Error()) {
				return nil, wire.ErrIsolationTooWeak
			}
			if strings.Contains(string(responseBody), wire.ErrBadCommit.Error()) {
				return nil, wire.ErrBadCommit
			}
			return nil, kv.ErrEmptyKey
		case http.StatusGone:
			if strings.Contains(string(responseBody), wire.ErrFeedTrimmed.Error()) {
				return nil, wire.ErrFeedTrimmed
			}
			return nil, wire.ErrSnapshotTooOld
		case http.StatusMisdirectedRequest:
			lastErr = wire.ErrNotLeader
			if leader := response.Header.Get(wire.LeaderHeader); leader != "" && leader != address {
				store.switchTo(leader)
			} else {
				store.switchTo(store.nextAfter(address))
				waitBeforeRetry(ctx)
			}
		case http.StatusServiceUnavailable, http.StatusConflict:
			lastErr = wire.ErrTimeout
			store.switchTo(store.nextAfter(address))
			waitBeforeRetry(ctx)
		default:
			return nil, fmt.Errorf("kvraft: %s %s: %d %s", method, address, response.StatusCode, strings.TrimSpace(string(responseBody)))
		}
	}
	return nil, fmt.Errorf("%w within %v: %w", ErrNoLeader, store.RetryFor, lastErr)
}

func waitBeforeRetry(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(50 * time.Millisecond):
	}
}
