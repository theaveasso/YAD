package kvraft

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsEndpoint(t *testing.T) {
	cluster := newHTTPCluster(t)
	leader := cluster.leaderURL()
	send(t, "PUT", leader+"/kv/color", "blue", nil)
	send(t, "GET", leader+"/kv/color", "", nil)

	status, body, _ := send(t, "GET", leader+"/metrics", "", nil)
	if status != http.StatusOK {
		t.Fatalf("GET /metrics: %d", status)
	}
	for _, want := range []string{
		`yad_raft_is_leader{group="1"} 1` + "\n",
		"\nyad_raft_term{group=\"1\"} ",
		`yad_requests_total{group="1",operation="put",outcome="ok"} 1` + "\n",
		`yad_request_duration_seconds_count{group="1",operation="get"} 1` + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics is missing %q; got:\n%s", want, body)
		}
	}
}

func metricsOf(t *testing.T, handler http.Handler) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	return recorder.Body.String()
}

func expectMetricLines(t *testing.T, who, body string, wanted ...string) {
	t.Helper()
	for _, want := range wanted {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("%s /metrics is missing %q; got:\n%s", who, want, body)
		}
	}
}

func TestForwardedRequestIsCountedOnceByTheNodeTheClientCalled(t *testing.T) {
	cluster := newHTTPCluster(t)
	followerID := cluster.followerID()
	leaderID := cluster.leader()
	if status, body, _ := send(t, "PUT", cluster.urls[followerID]+"/kv/color", "blue", nil); status != http.StatusNoContent {
		t.Fatalf("PUT on a follower: %d %q", status, body)
	}

	expectMetricLines(t, "follower", metricsOf(t, cluster.handlers[followerID]),
		`yad_requests_total{group="1",operation="put",outcome="ok"} 1`,
		`yad_request_duration_seconds_count{group="1",operation="put"} 1`,
	)
	leaderMetrics := metricsOf(t, cluster.handlers[leaderID])
	expectMetricLines(t, "leader", leaderMetrics, `yad_request_duration_seconds_count{group="1",operation="put"} 0`)
	if strings.Contains(leaderMetrics, `yad_requests_total{group="1",operation="put"`) {
		t.Errorf("the leader counted a request the follower already counted:\n%s", leaderMetrics)
	}
}

func TestUnreachableLeaderIsCountedAsForwardFailed(t *testing.T) {
	cluster := newHTTPCluster(t)
	followerID := cluster.followerID()
	leaderID := cluster.leader()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddress := closed.Addr().String()
	closed.Close()
	handler := httpForTest.newHandler(cluster.currentServers()[followerID], followerID, map[int]string{leaderID: deadAddress})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest("PUT", "/kv/color", strings.NewReader("blue")))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("PUT with the leader unreachable: %d, want 503", recorder.Code)
	}
	expectMetricLines(t, "follower", metricsOf(t, handler), `yad_requests_total{group="1",operation="put",outcome="forward_failed"} 1`)
}

func TestCancelledRequestIsCountedAsCancelled(t *testing.T) {
	cluster := newHTTPCluster(t)
	for _, role := range []string{"leader", "follower"} {
		id := cluster.leader()
		if role == "follower" {
			id = cluster.followerID()
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		request := httptest.NewRequest("PUT", "/kv/color", strings.NewReader("blue")).WithContext(ctx)
		cluster.handlers[id].ServeHTTP(httptest.NewRecorder(), request)
		expectMetricLines(t, role, metricsOf(t, cluster.handlers[id]), `yad_requests_total{group="1",operation="put",outcome="cancelled"} 1`)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestUnreadablePutBodyIsCounted(t *testing.T) {
	cluster := newHTTPCluster(t)
	handler := cluster.handlers[cluster.leader()]
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest("PUT", "/kv/color", failingReader{}))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("PUT with an unreadable body: %d, want 400", recorder.Code)
	}
	expectMetricLines(t, "leader", metricsOf(t, handler),
		`yad_requests_total{group="1",operation="put",outcome="bad_request"} 1`,
		`yad_request_duration_seconds_count{group="1",operation="put"} 1`,
	)
}
