package kvraft

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/theaveasso/YAD/internal/memstore"
)

type snapshotCall struct {
	index int
	term  int
	data  []byte
}

func TestOnSnapshotReceivesEachLocalSnapshot(t *testing.T) {
	var mu sync.Mutex
	var calls []snapshotCall
	options := ServerOptions{MaxRaftStateBytes: 1000, OnSnapshot: func(index, term int, data []byte) {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, snapshotCall{index: index, term: term, data: data})
	}}
	cluster := newTestClusterWith(t, 3, options)
	clerk := NewClerk(cluster.currentServers)
	for number := range 100 {
		if err := clerk.Put([]byte(fmt.Sprintf("k%d", number%10)), []byte(fmt.Sprint(number))); err != nil {
			t.Fatal(err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) == 0 {
		t.Fatal("OnSnapshot was never called")
	}
	for _, call := range calls {
		if call.index < 1 || call.term < 1 {
			t.Fatalf("OnSnapshot(index %d, term %d): want both >= 1", call.index, call.term)
		}
		if _, err := restoreSnapshot(memstore.New(), call.data); err != nil {
			t.Fatalf("OnSnapshot data at index %d does not decode: %v", call.index, err)
		}
	}
}

func TestExtraMetricsAppended(t *testing.T) {
	options := ServerOptions{ExtraMetrics: func(writer io.Writer) {
		io.WriteString(writer, "yad_extra_metric 7\n")
	}}
	cluster := newTestClusterWith(t, 3, options)
	handler := httpForTest.newHandler(cluster.currentServers()[0], 0, map[int]string{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(recorder.Body.String(), "yad_extra_metric 7\n") {
		t.Fatalf("/metrics is missing the extra metrics:\n%s", recorder.Body.String())
	}
}

func TestCheckSnapshot(t *testing.T) {
	store := memstore.New()
	store.Put([]byte("k"), []byte("v"))
	data, err := encodeSnapshot(store, stateWithClient(7, 3))
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckSnapshot(data); err != nil {
		t.Fatalf("CheckSnapshot(valid) = %v", err)
	}
	if err := CheckSnapshot([]byte("garbage")); err == nil {
		t.Fatal("CheckSnapshot accepted garbage")
	}
}
