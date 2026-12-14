package kvraft

import (
	"github.com/theaveasso/YAD/internal/kvclient"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRemoteStoreRetriesWrongGroup(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(response, "wrong group", http.StatusConflict)
			return
		}
		response.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	store := kvclient.NewRemoteStore([]string{strings.TrimPrefix(server.URL, "http://")})
	defer store.Close()
	if err := store.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("put after a 409: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("%d calls, want 2", calls.Load())
	}
}
