package kvraft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	Reset(shard int, at uint64, pairs []SnapshotPair) error
	Apply(event ChangeEvent) error
}

// Changes reads up to limit events of shard after position after, waiting up to wait (at most 1 s) for the first one.
func (store *RemoteStore) Changes(shard int, after uint64, limit int, wait time.Duration, consumer string) (ChangeBatch, error) {
	query := url.Values{}
	query.Set("after", strconv.FormatUint(after, 10))
	query.Set("limit", strconv.Itoa(limit))
	query.Set("wait", strconv.FormatInt(wait.Milliseconds(), 10))
	if consumer != "" {
		query.Set("consumer", consumer)
	}
	var batch ChangeBatch
	body, err := store.do(http.MethodGet, "/changes/"+strconv.Itoa(shard)+"?"+query.Encode(), nil)
	if err == nil {
		err = json.Unmarshal(body, &batch)
	}
	for _, event := range batch.Events {
		for index, write := range event.Writes {
			if err == nil && write.Base64 {
				event.Writes[index].Key, event.Writes[index].Value, err = fromBase64(write.Key, write.Value)
				event.Writes[index].Base64 = false
			}
		}
	}
	return batch, err
}

// SnapshotShard reads every live key of shard at its current clock, page by page, and returns that position with the keys.
// It holds the snapshot through the log while it pages, so the vacuum can't pass it however long the paging takes.
func (store *RemoteStore) SnapshotShard(shard int) (uint64, []SnapshotPair, error) {
	at, err := store.holdSnapshot(shard, latestPosition)
	if err != nil {
		return 0, nil, err
	}
	defer store.do(http.MethodPost, "/changes/"+strconv.Itoa(shard)+"/hold?release=1", nil)
	renewed := time.Now()
	var pairs []SnapshotPair
	query := url.Values{}
	pageSize := store.snapshotPageSize
	if pageSize == 0 {
		pageSize = snapshotPageSize
	}
	query.Set("limit", strconv.Itoa(pageSize))
	query.Set("at", strconv.FormatUint(at, 10))
	for {
		time.Sleep(store.snapshotPageDelay)
		if time.Since(renewed) > resyncHoldTTL/3 {
			if _, err := store.holdSnapshot(shard, at); err != nil {
				return 0, nil, err
			}
			renewed = time.Now()
		}
		var page SnapshotPage
		body, err := store.do(http.MethodGet, "/changes/"+strconv.Itoa(shard)+"/snapshot?"+query.Encode(), nil)
		if err == nil {
			err = json.Unmarshal(body, &page)
		}
		if err != nil {
			return 0, nil, err
		}
		for _, pair := range page.Pairs {
			if pair.Base64 {
				if pair.Key, pair.Value, err = fromBase64(pair.Key, pair.Value); err != nil {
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

func (store *RemoteStore) holdSnapshot(shard int, at uint64) (uint64, error) {
	path := "/changes/" + strconv.Itoa(shard) + "/hold"
	if at != latestPosition {
		path += "?at=" + strconv.FormatUint(at, 10)
	}
	body, err := store.do(http.MethodPost, path, nil)
	var held HoldResult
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
			at, pairs, err := store.SnapshotShard(shard)
			if errors.Is(err, ErrNoLeader) || errors.Is(err, ErrSnapshotTooOld) {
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
		batch, err := store.Changes(shard, position, maxChangesPerRead, maxChangesWait, consumer)
		switch {
		case errors.Is(err, ErrFeedTrimmed):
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

func pause(ctx context.Context, duration time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(duration):
	}
}
