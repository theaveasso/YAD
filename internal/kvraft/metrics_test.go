package kvraft

import (
	"net/http"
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
		"yad_raft_is_leader 1\n",
		"\nyad_raft_term ",
		`yad_requests_total{operation="put",outcome="ok"} 1` + "\n",
		`yad_request_duration_seconds_count{operation="get"} 1` + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics is missing %q; got:\n%s", want, body)
		}
	}
}
