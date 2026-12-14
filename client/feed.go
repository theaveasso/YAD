package client

import (
	"context"
	"math"

	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/wire"
)

// Position is a point in one shard's history: every committed write moves it forward by one.
type Position uint64

// FromSnapshot makes Follow start by handing the view a fresh snapshot of the shard.
const FromSnapshot Position = math.MaxUint64

// Snapshot is every key of one shard as of one position.
type Snapshot struct {
	Position Position
	Pairs    []Pair
}

// Write is one key a change set or deleted.
type Write struct {
	Key     string
	Value   []byte
	Deleted bool
}

// Change is one committed write or transaction of a shard; Position is where the shard stands after it.
type Change struct {
	Position Position
	Writes   []Write
}

// View is something Follow keeps up to date, such as a cache, a search index or a running total.
// Reset replaces everything it holds with a snapshot; Apply adds one change. An error from either stops Follow.
type View interface {
	Reset(snapshot Snapshot) error
	Apply(change Change) error
}

type followSettings struct {
	consumer string
}

// FollowOption changes how Follow reads the feed.
type FollowOption func(*followSettings)

// Consumer names the follower, so the shard keeps the changes it has not read yet and reports how far behind it is.
func Consumer(name string) FollowOption {
	return func(settings *followSettings) { settings.consumer = name }
}

// Snapshot reads every key of the shard that shardKey lives in, as of one position.
// Pass a {tag} to read that tag's shard; other keys may share it.
func (client *Client) Snapshot(ctx context.Context, shardKey string) (Snapshot, error) {
	session, err := client.borrow()
	if err != nil {
		return Snapshot{}, err
	}
	defer client.giveBack(session)
	at, pairs, err := session.SnapshotShardContext(ctx, shardctrl.ShardOf([]byte(shardKey)))
	if err != nil {
		return Snapshot{}, translate(err)
	}
	return snapshotOf(at, pairs)
}

// Follow hands view every change of the shard that shardKey lives in, in order, starting after from,
// until ctx ends or view returns an error. With FromSnapshot, or when the shard has already dropped the changes
// after from, view first gets Reset with a fresh snapshot.
func (client *Client) Follow(ctx context.Context, shardKey string, from Position, view View, options ...FollowOption) error {
	var settings followSettings
	for _, option := range options {
		option(&settings)
	}
	session, err := client.borrow()
	if err != nil {
		return err
	}
	defer client.giveBack(session)
	fromSnapshot := from == FromSnapshot
	if fromSnapshot {
		from = 0
	}
	return translate(session.FollowShard(ctx, shardctrl.ShardOf([]byte(shardKey)), uint64(from), fromSnapshot, settings.consumer, feedAdapter{view: view}))
}

type feedAdapter struct {
	view View
}

var _ kvclient.FeedHandler = feedAdapter{}

func (adapter feedAdapter) Reset(shard int, at uint64, pairs []wire.SnapshotPair) error {
	snapshot, err := snapshotOf(at, pairs)
	if err != nil {
		return err
	}
	return adapter.view.Reset(snapshot)
}

func (adapter feedAdapter) Apply(event wire.ChangeEvent) error {
	change := Change{Position: Position(event.Ts), Writes: make([]Write, len(event.Writes))}
	for index, write := range event.Writes {
		key, value, err := decode(write.Key, write.Value, write.Base64)
		if err != nil {
			return err
		}
		change.Writes[index] = Write{Key: key, Value: value, Deleted: write.Delete}
	}
	return adapter.view.Apply(change)
}

func snapshotOf(at uint64, stored []wire.SnapshotPair) (Snapshot, error) {
	snapshot := Snapshot{Position: Position(at), Pairs: make([]Pair, len(stored))}
	for index, pair := range stored {
		key, value, err := decode(pair.Key, pair.Value, pair.Base64)
		if err != nil {
			return Snapshot{}, err
		}
		snapshot.Pairs[index] = Pair{Key: key, Value: value}
	}
	return snapshot, nil
}

func decode(key, value string, encoded bool) (string, []byte, error) {
	if !encoded {
		return key, []byte(value), nil
	}
	key, value, err := wire.FromBase64(key, value)
	return key, []byte(value), err
}
