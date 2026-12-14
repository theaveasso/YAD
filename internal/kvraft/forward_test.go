package kvraft

import (
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type httpCluster struct {
	*testCluster
	urls     []string
	handlers []http.Handler
}

func newHTTPCluster(t *testing.T) *httpCluster {
	t.Helper()
	return newHTTPClusterWith(t, ServerOptions{})
}

func newHTTPClusterWith(t *testing.T, options ServerOptions) *httpCluster {
	t.Helper()
	cluster := &httpCluster{testCluster: newTestClusterWith(t, 3, options)}
	unstarted := make([]*httptest.Server, len(cluster.peers))
	peerHTTP := map[int]string{}
	for _, id := range cluster.peers {
		unstarted[id] = httptest.NewUnstartedServer(nil)
		peerHTTP[id] = unstarted[id].Listener.Addr().String()
	}
	for _, id := range cluster.peers {
		handler := httpForTest.newHandler(cluster.currentServers()[id], id, peerHTTP)
		cluster.handlers = append(cluster.handlers, handler)
		unstarted[id].Config.Handler = handler
		unstarted[id].Start()
		t.Cleanup(unstarted[id].Close)
		cluster.urls = append(cluster.urls, unstarted[id].URL)
	}
	return cluster
}

func (cluster *httpCluster) leaderURL() string {
	return cluster.urls[cluster.leader()]
}

func (cluster *httpCluster) followerURL() string {
	return cluster.urls[cluster.followerID()]
}

func (cluster *httpCluster) followerID() int {
	cluster.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		leaderID := cluster.leader()
		followerID := (leaderID + 1) % len(cluster.urls)
		if cluster.currentServers()[followerID].node.LeaderID() == leaderID {
			return followerID
		}
		time.Sleep(10 * time.Millisecond)
	}
	cluster.t.Fatal("no follower learned who the leader is within 3s")
	return 0
}

func send(t *testing.T, method, url, body string, headers map[string]string) (int, string, http.Header) {
	t.Helper()
	request, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	responseBody, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(responseBody), response.Header
}

func TestFollowerForwardsPut(t *testing.T) {
	cluster := newHTTPCluster(t)
	if status, body, _ := send(t, "PUT", cluster.followerURL()+"/kv/color", "blue", nil); status != http.StatusNoContent {
		t.Fatalf("PUT on a follower: %d %q, want 204", status, body)
	}
	if status, body, _ := send(t, "GET", cluster.leaderURL()+"/kv/color", "", nil); status != http.StatusOK || body != "blue" {
		t.Fatalf("GET on the leader: %d %q, want 200 \"blue\"", status, body)
	}
}

func TestFollowerForwardsGet(t *testing.T) {
	cluster := newHTTPCluster(t)
	send(t, "PUT", cluster.leaderURL()+"/kv/color", "blue", nil)
	if status, body, _ := send(t, "GET", cluster.followerURL()+"/kv/color", "", nil); status != http.StatusOK || body != "blue" {
		t.Fatalf("GET on a follower: %d %q, want 200 \"blue\"", status, body)
	}
}

func TestForwardedRequestIsNotForwardedAgain(t *testing.T) {
	cluster := newHTTPCluster(t)
	status, body, headers := send(t, "GET", cluster.followerURL()+"/kv/color", "", map[string]string{wire.ForwardedHeader: "1"})
	if status != http.StatusMisdirectedRequest {
		t.Fatalf("already-forwarded GET on a follower: %d %q, want 421", status, body)
	}
	if headers.Get(wire.LeaderHeader) == "" {
		t.Fatal("421 without the X-Leader-HTTP header")
	}
}

func TestForwardKeepsClientHeaders(t *testing.T) {
	cluster := newHTTPCluster(t)
	retry := map[string]string{wire.ClientIDHeader: "77", wire.SequenceHeader: "1"}
	follower := cluster.followerURL()
	if status, body, _ := send(t, "PUT", follower+"/kv/color", "v1", retry); status != http.StatusNoContent {
		t.Fatalf("first PUT: %d %q, want 204", status, body)
	}
	send(t, "PUT", follower+"/kv/color", "v2", retry)
	if status, body, _ := send(t, "GET", cluster.leaderURL()+"/kv/color", "", nil); body != "v1" {
		t.Fatalf("after a retried PUT with the same client ID and sequence: %d %q, want \"v1\" (the retry must be recognised as a duplicate)", status, body)
	}
}

func TestForwardKeepsEscapedKeys(t *testing.T) {
	cluster := newHTTPCluster(t)
	for _, escapedKey := range []string{"a%3Fb", "x%2Fy", "h%23i"} {
		if status, body, _ := send(t, "PUT", cluster.followerURL()+"/kv/"+escapedKey, "value-"+escapedKey, nil); status != http.StatusNoContent {
			t.Errorf("PUT /kv/%s on a follower: %d %q, want 204", escapedKey, status, body)
			continue
		}
		if status, body, _ := send(t, "GET", cluster.leaderURL()+"/kv/"+escapedKey, "", nil); status != http.StatusOK || body != "value-"+escapedKey {
			t.Errorf("GET /kv/%s on the leader: %d %q, want 200 %q", escapedKey, status, body, "value-"+escapedKey)
		}
	}
}
