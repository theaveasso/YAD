// Package s3fake is an in-memory S3 for tests that checks every signature.
package s3fake

import (
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/theaveasso/YAD/internal/objectstore"
)

const continuationPrefix = "page+"

// Server is an http.Handler that behaves like a small S3.
type Server struct {
	credentials objectstore.Credentials

	mu        sync.Mutex
	objects   map[string][]byte
	pageSize  int
	failing   bool
	listCalls int
}

// New returns an empty fake that accepts requests signed with credentials.
func New(credentials objectstore.Credentials) *Server {
	return &Server{credentials: credentials, objects: map[string][]byte{}, pageSize: 1000}
}

// SetPageSize sets how many keys one list response returns.
func (server *Server) SetPageSize(size int) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.pageSize = size
}

// SetFailing makes every request fail with 500 while failing is true.
func (server *Server) SetFailing(failing bool) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.failing = failing
}

// ListCalls returns how many list requests the fake has answered.
func (server *Server) ListCalls() int {
	server.mu.Lock()
	defer server.mu.Unlock()
	return server.listCalls
}

// Keys returns every stored "bucket/key", sorted.
func (server *Server) Keys() []string {
	server.mu.Lock()
	defer server.mu.Unlock()
	var keys []string
	for key := range server.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func (server *Server) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		http.Error(response, err.Error(), http.StatusBadRequest)
		return
	}
	if err := objectstore.Verify(request, body, server.credentials); err != nil {
		http.Error(response, "SignatureDoesNotMatch", http.StatusForbidden)
		return
	}

	server.mu.Lock()
	defer server.mu.Unlock()
	if server.failing {
		http.Error(response, "InternalError", http.StatusInternalServerError)
		return
	}

	bucket, key, _ := strings.Cut(strings.TrimPrefix(request.URL.Path, "/"), "/")
	switch {
	case request.Method == http.MethodPut && key != "":
		if _, exists := server.objects[bucket+"/"+key]; exists && request.Header.Get("If-None-Match") == "*" {
			http.Error(response, "PreconditionFailed", http.StatusPreconditionFailed)
			return
		}
		server.objects[bucket+"/"+key] = body
	case request.Method == http.MethodGet && key != "":
		data, found := server.objects[bucket+"/"+key]
		if !found {
			http.Error(response, "NoSuchKey", http.StatusNotFound)
			return
		}
		response.Write(data)
	case request.Method == http.MethodGet && request.URL.Query().Get("list-type") == "2":
		server.list(response, bucket, request.URL.Query().Get("prefix"), request.URL.Query().Get("continuation-token"))
	default:
		http.Error(response, "NotImplemented", http.StatusNotImplemented)
	}
}

type listResult struct {
	XMLName  xml.Name `xml:"ListBucketResult"`
	Contents []struct {
		Key string
	}
	IsTruncated           bool
	NextContinuationToken string `xml:",omitempty"`
}

func (server *Server) list(response http.ResponseWriter, bucket, prefix, continuationToken string) {
	server.listCalls++
	var keys []string
	for stored := range server.objects {
		storedBucket, key, _ := strings.Cut(stored, "/")
		if storedBucket == bucket && strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)

	start := 0
	if continuationToken != "" {
		parsed, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(continuationToken, continuationPrefix), "="))
		if err != nil {
			http.Error(response, "InvalidArgument", http.StatusBadRequest)
			return
		}
		start = parsed
	}
	end := min(start+server.pageSize, len(keys))

	var result listResult
	for _, key := range keys[start:end] {
		result.Contents = append(result.Contents, struct{ Key string }{Key: key})
	}
	if end < len(keys) {
		result.IsTruncated = true
		result.NextContinuationToken = continuationPrefix + strconv.Itoa(end) + "="
	}
	response.Header().Set("Content-Type", "application/xml")
	xml.NewEncoder(response).Encode(result)
}
