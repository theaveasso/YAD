package kvraft

import (
	"bytes"
	"errors"
	"fmt"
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
	retryFor      time.Duration
	scanPage      int
	dropCutRanges bool

	clientID uint64
	sequence atomic.Uint64

	mu        sync.Mutex
	preferred string

	snapshotPageSize  int
	snapshotPageDelay time.Duration
}

func NewRemoteStore(addresses []string) *RemoteStore {
	return &RemoteStore{
		addresses:  addresses,
		httpClient: &http.Client{Timeout: 3 * time.Second},
		retryFor:   5 * time.Second,
		preferred:  addresses[0],
		clientID:   rand.Uint64() | 1,
	}
}

func keyPath(key []byte) string {
	return "/kv/" + url.PathEscape(string(key))
}

func (store *RemoteStore) Get(key []byte) ([]byte, error) {
	return store.do(http.MethodGet, keyPath(key), nil)
}

func (store *RemoteStore) Put(key, value []byte) error {
	if len(key) == 0 {
		return kv.ErrEmptyKey
	}
	_, err := store.do(http.MethodPut, keyPath(key), value)
	return err
}

func (store *RemoteStore) Delete(key []byte) error {
	_, err := store.do(http.MethodDelete, keyPath(key), nil)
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

func (store *RemoteStore) do(method, path string, body []byte) ([]byte, error) {
	if method == http.MethodGet {
		path = withReadMode(path, store.ReadMode)
	}
	sequence := store.sequence.Add(1)
	deadline := time.Now().Add(store.retryFor)
	var lastErr error
	for time.Now().Before(deadline) {
		address := store.target()
		request, err := http.NewRequest(method, "http://"+address+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		request.Header.Set(ClientIDHeader, strconv.FormatUint(store.clientID, 10))
		request.Header.Set(SequenceHeader, strconv.FormatUint(sequence, 10))
		response, err := store.httpClient.Do(request)
		if err != nil {
			lastErr = err
			store.switchTo(store.nextAfter(address))
			time.Sleep(50 * time.Millisecond)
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
			if strings.Contains(string(responseBody), errBadReadMode.Error()) {
				return nil, errBadReadMode
			}
			if strings.Contains(string(responseBody), errBadFeedRequest.Error()) {
				return nil, errBadFeedRequest
			}
			if strings.Contains(string(responseBody), ErrCrossShard.Error()) {
				return nil, ErrCrossShard
			}
			if strings.Contains(string(responseBody), ErrBadRange.Error()) {
				return nil, ErrBadRange
			}
			if strings.Contains(string(responseBody), ErrIsolationTooWeak.Error()) {
				return nil, ErrIsolationTooWeak
			}
			if strings.Contains(string(responseBody), ErrBadCommit.Error()) {
				return nil, ErrBadCommit
			}
			return nil, kv.ErrEmptyKey
		case http.StatusGone:
			if strings.Contains(string(responseBody), ErrFeedTrimmed.Error()) {
				return nil, ErrFeedTrimmed
			}
			return nil, ErrSnapshotTooOld
		case http.StatusMisdirectedRequest:
			lastErr = ErrNotLeader
			if leader := response.Header.Get(LeaderHeader); leader != "" && leader != address {
				store.switchTo(leader)
			} else {
				store.switchTo(store.nextAfter(address))
				time.Sleep(50 * time.Millisecond)
			}
		case http.StatusServiceUnavailable, http.StatusConflict:
			lastErr = ErrTimeout
			store.switchTo(store.nextAfter(address))
			time.Sleep(50 * time.Millisecond)
		default:
			return nil, fmt.Errorf("kvraft: %s %s: %d %s", method, address, response.StatusCode, strings.TrimSpace(string(responseBody)))
		}
	}
	return nil, fmt.Errorf("%w within %v: %w", ErrNoLeader, store.retryFor, lastErr)
}
