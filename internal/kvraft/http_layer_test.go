package kvraft_test

import (
	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"github.com/theaveasso/YAD/internal/kvraft"
)

func init() {
	kvraft.UseHTTPLayerForTest(
		kvhttp.NewHandler,
		func(token string) kvraft.ShardTransport { return kvhttp.NewShardTransport(token) },
		func(token string) backup.GroupClient { return kvhttp.NewBackupGroupClient(token) },
		kvhttp.RouteTimeout,
	)
}
