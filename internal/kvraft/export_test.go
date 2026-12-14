package kvraft

import (
	"net/http"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
)

// httpForTest is the HTTP layer, which lives in internal/kvhttp. kvraft cannot import it (kvhttp imports kvraft),
// so the package kvraft_test file http_layer_test.go fills it in before any test runs.
var httpForTest struct {
	newHandler           func(server *Server, id int, peerHTTP map[int]string) http.Handler
	newShardTransport    func(token string) ShardTransport
	newBackupGroupClient func(token string) backup.GroupClient
	routeTimeout         time.Duration
}

// UseHTTPLayerForTest hands this package's tests the HTTP layer they run clusters with.
func UseHTTPLayerForTest(newHandler func(server *Server, id int, peerHTTP map[int]string) http.Handler, newShardTransport func(token string) ShardTransport, newBackupGroupClient func(token string) backup.GroupClient, routeTimeout time.Duration) {
	httpForTest.newHandler = newHandler
	httpForTest.newShardTransport = newShardTransport
	httpForTest.newBackupGroupClient = newBackupGroupClient
	httpForTest.routeTimeout = routeTimeout
}
