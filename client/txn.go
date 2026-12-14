package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/wire"
)

var (
	// ErrConflict is returned by Update when its transaction kept losing to concurrent ones.
	ErrConflict = errors.New("client: the transaction kept conflicting with others")
	// ErrTxnDone is returned by a Txn used after the Update attempt that made it has ended.
	ErrTxnDone = errors.New("client: the transaction is over; use the Txn only inside the function given to Update")
)

const (
	maxAttempts    = 10
	firstBackoff   = 10 * time.Millisecond
	largestBackoff = 200 * time.Millisecond
)

// Txn is a transaction in progress: reads see one snapshot, writes stay buffered until Update commits them.
// All its keys must be in one shard; give them the same {tag}. A Txn is not safe for concurrent use.
type Txn struct {
	done      bool
	ctx       context.Context
	remote    *kvclient.RemoteStore
	isolation wire.Isolation
	started   *kvclient.RemoteTxn
}

// UpdateOption changes how Update runs its transaction.
type UpdateOption func(*Txn)

// Serializable makes the commit also fail when something the transaction read changed, which prevents write skew
// and phantoms; the default, snapshot isolation, only checks the keys it writes.
func Serializable() UpdateOption {
	return func(txn *Txn) { txn.isolation = wire.IsolationSerializable }
}

// Update runs work in a transaction and commits what it wrote. When the commit loses to a concurrent transaction,
// Update runs work again on a fresh snapshot after a random pause, up to 10 times, then returns ErrConflict.
// When work returns an error, nothing is committed and Update returns that error without retrying,
// except ErrSnapshotTooOld, which a fresh snapshot fixes.
func (client *Client) Update(ctx context.Context, work func(txn *Txn) error, options ...UpdateOption) error {
	session, err := client.borrow()
	if err != nil {
		return err
	}
	defer client.giveBack(session)
	backoff := firstBackoff
	for range maxAttempts {
		txn := &Txn{ctx: ctx, remote: session, isolation: wire.IsolationSnapshot}
		for _, option := range options {
			option(txn)
		}
		err := work(txn)
		txn.done = err != nil
		committed := false
		if err == nil {
			committed, err = txn.commit()
			txn.done = true
		}
		err = translate(err)
		if committed || (err != nil && !errors.Is(err, ErrSnapshotTooOld)) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(rand.N(backoff)):
		}
		backoff = min(2*backoff, largestBackoff)
	}
	return ErrConflict
}

// Get returns the value of key in the transaction's snapshot, or ErrNotFound; it sees the transaction's own writes.
func (txn *Txn) Get(key string) ([]byte, error) {
	started, err := txn.begin(key)
	if err != nil {
		return nil, err
	}
	value, err := started.Get([]byte(key))
	return value, translate(err)
}

// Put buffers a write of value to key.
func (txn *Txn) Put(key string, value []byte) error {
	started, err := txn.begin(key)
	if err != nil {
		return err
	}
	return translate(started.Put([]byte(key), value))
}

// Delete buffers the removal of key.
func (txn *Txn) Delete(key string) error {
	started, err := txn.begin(key)
	if err != nil {
		return err
	}
	return translate(started.Delete([]byte(key)))
}

// Scan returns up to limit pairs under prefix in the transaction's snapshot; prefix must start with a {tag}.
func (txn *Txn) Scan(prefix string, limit int) ([]Pair, error) {
	if wire.LeadingTag([]byte(prefix)) == nil {
		return nil, ErrNeedsTag
	}
	started, err := txn.begin(prefix)
	if err != nil {
		return nil, err
	}
	stored, err := started.ScanPrefix([]byte(prefix), limit)
	if err != nil {
		return nil, translate(err)
	}
	return pairsOf(stored), nil
}

func (txn *Txn) begin(key string) (*kvclient.RemoteTxn, error) {
	if txn.done {
		return nil, ErrTxnDone
	}
	if txn.started != nil {
		return txn.started, nil
	}
	started, err := txn.remote.BeginContext(txn.ctx, []byte(key), txn.isolation)
	if err != nil {
		return nil, translate(err)
	}
	txn.started = started
	return started, nil
}

func (txn *Txn) commit() (bool, error) {
	if txn.started == nil {
		return true, nil
	}
	outcome, err := txn.started.Commit()
	if err != nil {
		return false, err
	}
	if outcome.Committed {
		return true, nil
	}
	switch outcome.Reason {
	case wire.AbortWriteConflict, wire.AbortReadConflict, wire.AbortReadRangeConflict, wire.AbortSnapshotTooOld:
		return false, nil
	}
	return false, errors.New("client: the commit was refused: " + outcome.Reason)
}
