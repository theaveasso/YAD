package kvraft

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

type commitWrite struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

type commitRequest struct {
	Shard     int           `json:"shard"`
	Snapshot  uint64        `json:"snapshot"`
	Isolation Isolation     `json:"isolation,omitempty"`
	Reads     []string      `json:"reads,omitempty"`
	Writes    []commitWrite `json:"writes"`
}

// RemoteTxn is a single-shard transaction: reads at its snapshot, writes buffered here until Commit.
type RemoteTxn struct {
	store     *RemoteStore
	isolation Isolation
	started   BeginResult
	reads     []string
	readSeen  map[string]bool
	writes    []commitWrite
	written   map[string]int
}

// Begin starts a transaction in the shard of key; every key it touches must be in that shard.
func (store *RemoteStore) Begin(key []byte, isolation Isolation) (*RemoteTxn, error) {
	body, err := store.do(http.MethodPost, "/txn/begin?key="+url.QueryEscape(string(key)), nil)
	if err != nil {
		return nil, err
	}
	txn := &RemoteTxn{store: store, isolation: isolation, readSeen: map[string]bool{}, written: map[string]int{}}
	if err := json.Unmarshal(body, &txn.started); err != nil {
		return nil, err
	}
	return txn, nil
}

// Snapshot is the shard and the shard clock this transaction reads at.
func (txn *RemoteTxn) Snapshot() BeginResult {
	return txn.started
}

func (txn *RemoteTxn) checkShard(key []byte) error {
	if shardctrl.ShardOf(key) != txn.started.Shard {
		return ErrCrossShard
	}
	return nil
}

// Get returns the transaction's own buffered write of key, or the value at the snapshot.
func (txn *RemoteTxn) Get(key []byte) ([]byte, error) {
	if err := txn.checkShard(key); err != nil {
		return nil, err
	}
	if position, found := txn.written[string(key)]; found {
		if txn.writes[position].Delete {
			return nil, kv.ErrNotFound
		}
		return []byte(txn.writes[position].Value), nil
	}
	if !txn.readSeen[string(key)] {
		txn.readSeen[string(key)] = true
		txn.reads = append(txn.reads, string(key))
	}
	path := keyPath(key) + "?shard=" + strconv.Itoa(txn.started.Shard) + "&snapshot=" + strconv.FormatUint(txn.started.Snapshot, 10)
	return txn.store.do(http.MethodGet, path, nil)
}

func (txn *RemoteTxn) buffer(write commitWrite) error {
	if err := txn.checkShard([]byte(write.Key)); err != nil {
		return err
	}
	if position, found := txn.written[write.Key]; found {
		txn.writes[position] = write
		return nil
	}
	txn.written[write.Key] = len(txn.writes)
	txn.writes = append(txn.writes, write)
	return nil
}

// Put buffers a write; nothing is sent until Commit.
func (txn *RemoteTxn) Put(key, value []byte) error {
	return txn.buffer(commitWrite{Key: string(key), Value: string(value)})
}

// Delete buffers a delete; nothing is sent until Commit.
func (txn *RemoteTxn) Delete(key []byte) error {
	return txn.buffer(commitWrite{Key: string(key), Delete: true})
}

// Commit sends the snapshot, the writes and (serializable only) the reads; an abort is an outcome, not an error.
// A read-only transaction has nothing to check: it read one snapshot, so it commits without a request.
func (txn *RemoteTxn) Commit() (CommitOutcome, error) {
	request := commitRequest{Shard: txn.started.Shard, Snapshot: txn.started.Snapshot, Isolation: txn.isolation, Writes: txn.writes}
	if txn.isolation == IsolationSerializable {
		request.Reads = txn.reads
	}
	if len(request.Writes) == 0 {
		return CommitOutcome{Committed: true}, nil
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		return CommitOutcome{}, err
	}
	body, err := txn.store.do(http.MethodPost, "/txn/commit", encoded)
	if err != nil {
		return CommitOutcome{}, err
	}
	var outcome CommitOutcome
	err = json.Unmarshal(body, &outcome)
	return outcome, err
}
