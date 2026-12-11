package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	return address
}

func TestProbeTellsStoppedFromUnreachable(t *testing.T) {
	running := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {}))
	defer running.Close()
	live := strings.TrimPrefix(running.URL, "http://")
	stopped := closedAddress(t)
	unresolvable := "yad-g1-0.yad-g1.default.svc.cluster.local.invalid:8000"

	answering, unknown := probeAddresses([]string{live, stopped, unresolvable})
	if !slices.Equal(answering, []string{live}) || !slices.Equal(unknown, []string{unresolvable}) {
		t.Fatalf("answering %v, unknown %v; want [%s] and [%s] (a refused connection means stopped)", answering, unknown, live, unresolvable)
	}
}

func TestRestoreRefusesWhenItCannotSeeTheCluster(t *testing.T) {
	if err := checkNothingRuns(nil, []string{"yad-g1-0:8000"}, false); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("no address reachable, no --force: %v, want a refusal that names --force", err)
	}
	if err := checkNothingRuns(nil, []string{"yad-g1-0:8000"}, true); err != nil {
		t.Fatalf("no address reachable, with --force: %v", err)
	}
	if err := checkNothingRuns([]string{"127.0.0.1:1"}, nil, true); err == nil || !strings.Contains(err.Error(), "still answer") {
		t.Fatalf("a node answers, even with --force: %v, want a refusal", err)
	}
	if err := checkNothingRuns(nil, nil, false); err != nil {
		t.Fatalf("every address refused the connection: %v, want go ahead", err)
	}
}
