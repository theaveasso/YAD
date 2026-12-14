// Package client talks to a YAD cluster: reads, writes, transactions, snapshots and the change feed.
//
// Keys are strings. A key that starts with a {tag} lives in the shard of that tag, so keys sharing a tag can be
// scanned together and changed in one transaction.
package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/wire"
)

var (
	// ErrNotFound is returned when a key has no value.
	ErrNotFound = errors.New("client: key not found")
	// ErrNeedsTag is returned by Scan when the prefix does not start with a {tag}.
	ErrNeedsTag = errors.New("client: a scan prefix must start with a {tag}, or it would miss the shards its keys live in")
	// ErrEmptyKey is returned for a key of zero length.
	ErrEmptyKey = errors.New("client: empty key")
	// ErrCrossShard is returned when one transaction touches keys of two shards; give its keys the same {tag}.
	ErrCrossShard = errors.New("client: a transaction may only touch keys of one shard; give them the same {tag}")
	// ErrSnapshotTooOld is returned when a transaction's snapshot was cleaned up before it finished;
	// Update retries it on a fresh snapshot.
	ErrSnapshotTooOld = errors.New("client: the transaction's snapshot is no longer kept")
	// ErrNoLeader is returned when no replica could serve the call within the retry window:
	// the cluster is electing a leader, or unreachable.
	ErrNoLeader = errors.New("client: no leader answered")
	// ErrClosed is returned by calls made after Close.
	ErrClosed = errors.New("client: closed")
)

// Client is a connection to one cluster; it is safe for concurrent use.
//
// The cluster applies each client's writes once, in order, even when a retry sends one twice. That needs one
// request at a time per client identity, so Client keeps a pool of sessions, each its own identity, and every call
// borrows one. The pool grows to the most calls ever in flight at once.
type Client struct {
	replicas []string
	mu       sync.Mutex
	idle     []*kvclient.RemoteStore
	closed   bool
}

// Pair is one key and its value.
type Pair struct {
	Key   string
	Value []byte
}

// Dial connects to the cluster whose replicas listen at addresses, a comma-separated list of host:port.
// Any replica will do: requests are forwarded to the leader of the shard they touch.
func Dial(addresses string) (*Client, error) {
	var replicas []string
	for _, address := range strings.Split(addresses, ",") {
		if address = strings.TrimSpace(address); address != "" {
			replicas = append(replicas, address)
		}
	}
	if len(replicas) == 0 {
		return nil, errors.New("client: no address to dial")
	}
	return &Client{replicas: replicas}, nil
}

func (client *Client) borrow() (*kvclient.RemoteStore, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.closed {
		return nil, ErrClosed
	}
	if count := len(client.idle); count > 0 {
		session := client.idle[count-1]
		client.idle = client.idle[:count-1]
		return session, nil
	}
	return kvclient.NewRemoteStore(client.replicas), nil
}

func (client *Client) giveBack(session *kvclient.RemoteStore) {
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.closed {
		session.Close()
		return
	}
	client.idle = append(client.idle, session)
}

// Close releases the client's connections; calls still running finish, later calls return ErrClosed.
func (client *Client) Close() error {
	client.mu.Lock()
	defer client.mu.Unlock()
	client.closed = true
	for _, session := range client.idle {
		session.Close()
	}
	client.idle = nil
	return nil
}

// Get returns the value of key, or ErrNotFound.
func (client *Client) Get(ctx context.Context, key string) ([]byte, error) {
	session, err := client.borrow()
	if err != nil {
		return nil, err
	}
	defer client.giveBack(session)
	value, err := session.GetContext(ctx, []byte(key))
	return value, translate(err)
}

// Put sets key to value.
func (client *Client) Put(ctx context.Context, key string, value []byte) error {
	session, err := client.borrow()
	if err != nil {
		return err
	}
	defer client.giveBack(session)
	return translate(session.PutContext(ctx, []byte(key), value))
}

// Delete removes key; deleting a missing key is not an error.
func (client *Client) Delete(ctx context.Context, key string) error {
	session, err := client.borrow()
	if err != nil {
		return err
	}
	defer client.giveBack(session)
	return translate(session.DeleteContext(ctx, []byte(key)))
}

// Scan returns up to limit pairs whose keys start with prefix, in key order, all as of one moment;
// a limit of 0 or less returns them all.
// The prefix must start with a {tag}: the pairs come from that tag's shard.
func (client *Client) Scan(ctx context.Context, prefix string, limit int) ([]Pair, error) {
	if wire.LeadingTag([]byte(prefix)) == nil {
		return nil, ErrNeedsTag
	}
	session, err := client.borrow()
	if err != nil {
		return nil, err
	}
	defer client.giveBack(session)
	txn, err := session.BeginContext(ctx, []byte(prefix), wire.IsolationSnapshot)
	if err != nil {
		return nil, translate(err)
	}
	stored, err := txn.ScanPrefix([]byte(prefix), limit)
	if err != nil {
		return nil, translate(err)
	}
	return pairsOf(stored), nil
}

func pairsOf(stored []kv.KV) []Pair {
	pairs := make([]Pair, len(stored))
	for index, pair := range stored {
		pairs[index] = Pair{Key: string(pair.Key), Value: pair.Value}
	}
	return pairs
}

func translate(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, kv.ErrNotFound):
		return ErrNotFound
	case errors.Is(err, kv.ErrEmptyKey):
		return ErrEmptyKey
	case errors.Is(err, wire.ErrCrossShard):
		return ErrCrossShard
	case errors.Is(err, wire.ErrSnapshotTooOld):
		return ErrSnapshotTooOld
	case errors.Is(err, kvclient.ErrNoLeader):
		return fmt.Errorf("%w: %w", ErrNoLeader, err)
	}
	return err
}
