package kvclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/wire"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	followRetryPause = 100 * time.Millisecond
	snapshotPageSize = 500
)

// ErrFeedGap means a consumer received an event that is not the one right after its position.
var ErrFeedGap = errors.New("kvraft: change feed skipped an event")

// FeedHandler receives one shard's changes in order. Reset replaces everything known about the shard with its keys at position at.
type FeedHandler interface {
	Reset(shard int, at uint64, pairs []wire.SnapshotPair) error
	Apply(event wire.ChangeEvent) error
}

// Changes reads up to limit events of shard after position after, waiting up to wait (at most 1 s) for the first one.
func (store *RemoteStore) Changes(shard int, after uint64, limit int, wait time.Duration, consumer string) (wire.ChangeBatch, error) {
	return store.ChangesContext(context.Background(), shard, after, limit, wait, consumer)
}

// ChangesContext is Changes that gives up once ctx is done.
func (store *RemoteStore) ChangesContext(ctx context.Context, shard int, after uint64, limit int, wait time.Duration, consumer string) (wire.ChangeBatch, error) {
	query := url.Values{}
	query.Set("after", strconv.FormatUint(after, 10))
	query.Set("limit", strconv.Itoa(limit))
	query.Set("wait", strconv.FormatInt(wait.Milliseconds(), 10))
	if consumer != "" {
		query.Set("consumer", consumer)
	}
	var batch wire.ChangeBatch
	body, err := store.do(ctx, http.MethodGet, "/changes/"+strconv.Itoa(shard)+"?"+query.Encode(), nil)
	if err == nil {
		err = json.Unmarshal(body, &batch)
	}
	for _, event := range batch.Events {
		for index, write := range event.Writes {
			if err == nil && write.Base64 {
				event.Writes[index].Key, event.Writes[index].Value, err = wire.FromBase64(write.Key, write.Value)
				event.Writes[index].Base64 = false
			}
		}
	}
	return batch, err
}

// SnapshotShard reads every live key of shard at its current clock, page by page, and returns that position with the keys.
// It holds the snapshot through the log while it pages, so the vacuum can't pass it however long the paging takes.
func (store *RemoteStore) SnapshotShard(shard int) (uint64, []wire.SnapshotPair, error) {
	return store.SnapshotShardContext(context.Background(), shard)
}

// SnapshotShardContext is SnapshotShard that gives up once ctx is done.
func (store *RemoteStore) SnapshotShardContext(ctx context.Context, shard int) (uint64, []wire.SnapshotPair, error) {
	at, err := store.holdSnapshot(ctx, shard, wire.LatestPosition)
	if err != nil {
		return 0, nil, err
	}
	defer store.releaseHold(ctx, shard)
	renewed := time.Now()
	var pairs []wire.SnapshotPair
	query := url.Values{}
	pageSize := store.SnapshotPageSize
	if pageSize == 0 {
		pageSize = snapshotPageSize
	}
	query.Set("limit", strconv.Itoa(pageSize))
	query.Set("at", strconv.FormatUint(at, 10))
	for {
		time.Sleep(store.SnapshotPageDelay)
		if time.Since(renewed) > wire.ResyncHoldTTL/3 {
			if _, err := store.holdSnapshot(ctx, shard, at); err != nil {
				return 0, nil, err
			}
			renewed = time.Now()
		}
		var page wire.SnapshotPage
		body, err := store.do(ctx, http.MethodGet, "/changes/"+strconv.Itoa(shard)+"/snapshot?"+query.Encode(), nil)
		if err == nil {
			err = json.Unmarshal(body, &page)
		}
		if err != nil {
			return 0, nil, err
		}
		for _, pair := range page.Pairs {
			if pair.Base64 {
				if pair.Key, pair.Value, err = wire.FromBase64(pair.Key, pair.Value); err != nil {
					return 0, nil, err
				}
				pair.Base64 = false
			}
			pairs = append(pairs, pair)
		}
		if !page.More {
			return at, pairs, nil
		}
		query.Set("after", page.Next)
	}
}

func (store *RemoteStore) releaseHold(ctx context.Context, shard int) {
	releasing, cancel := context.WithTimeout(context.WithoutCancel(ctx), holdReleaseBudget)
	defer cancel()
	store.do(releasing, http.MethodPost, "/changes/"+strconv.Itoa(shard)+"/hold?release=1", nil)
}

func (store *RemoteStore) holdSnapshot(ctx context.Context, shard int, at uint64) (uint64, error) {
	path := "/changes/" + strconv.Itoa(shard) + "/hold"
	if at != wire.LatestPosition {
		path += "?at=" + strconv.FormatUint(at, 10)
	}
	body, err := store.do(ctx, http.MethodPost, path, nil)
	var held wire.HoldResult
	if err == nil {
		err = json.Unmarshal(body, &held)
	}
	return held.At, err
}

// FollowShard hands handler every change of shard after position, in order, until ctx ends or handler fails.
// With fromSnapshot, or when the feed no longer holds position, it first resyncs from a snapshot of the shard.
func (store *RemoteStore) FollowShard(ctx context.Context, shard int, position uint64, fromSnapshot bool, consumer string, handler FeedHandler) error {
	resync := fromSnapshot
	for ctx.Err() == nil {
		if resync {
			at, pairs, err := store.SnapshotShardContext(ctx, shard)
			if errors.Is(err, ErrNoLeader) || errors.Is(err, wire.ErrSnapshotTooOld) {
				pause(ctx, followRetryPause)
				continue
			}
			if err != nil {
				return err
			}
			if err := handler.Reset(shard, at, pairs); err != nil {
				return err
			}
			position, resync = at, false
		}
		batch, err := store.ChangesContext(ctx, shard, position, wire.MaxChangesPerRead, wire.MaxChangesWait, consumer)
		switch {
		case errors.Is(err, wire.ErrFeedTrimmed):
			resync = true
			continue
		case errors.Is(err, ErrNoLeader):
			pause(ctx, followRetryPause)
			continue
		case err != nil:
			return err
		}
		for _, event := range batch.Events {
			if event.Ts != position+1 {
				return fmt.Errorf("%w: shard %d position %d, next event %d", ErrFeedGap, shard, position, event.Ts)
			}
			if err := handler.Apply(event); err != nil {
				return err
			}
			position = event.Ts
		}
	}
	return ctx.Err()
}

const holdReleaseBudget = time.Second

func pause(ctx context.Context, duration time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(duration):
	}
}
