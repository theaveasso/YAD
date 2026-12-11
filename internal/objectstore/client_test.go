package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/theaveasso/YAD/internal/objectstore"
	"github.com/theaveasso/YAD/internal/objectstore/s3fake"
)

var testCredentials = objectstore.Credentials{AccessKeyID: "test-key", SecretAccessKey: "test-secret"}

func newFakeClient(t *testing.T, credentials objectstore.Credentials) (*objectstore.Client, *s3fake.Server) {
	t.Helper()
	fake := s3fake.New(testCredentials)
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client := objectstore.New(objectstore.Config{Endpoint: server.URL, Region: "us-east-1", Bucket: "yad-snapshots", Credentials: credentials})
	return client, fake
}

func TestPutThenGet(t *testing.T) {
	client, _ := newFakeClient(t, testCredentials)
	ctx := context.Background()
	data := []byte("snapshot bytes \x00\x01")
	if err := client.Put(ctx, "snapshots/node-1/00000000000000000042-3.snap", data); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := client.Get(ctx, "snapshots/node-1/00000000000000000042-3.snap")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get = %q, want %q", got, data)
	}
}

func TestGetMissingIsNotFound(t *testing.T) {
	client, _ := newFakeClient(t, testCredentials)
	if _, err := client.Get(context.Background(), "snapshots/none"); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("Get missing: %v, want ErrNotFound", err)
	}
}

func TestListFollowsPages(t *testing.T) {
	client, fake := newFakeClient(t, testCredentials)
	fake.SetPageSize(2)
	ctx := context.Background()
	var want []string
	for index := range 5 {
		key := fmt.Sprintf("snapshots/node-%d/a.snap", index)
		want = append(want, key)
		if err := client.Put(ctx, key, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Put(ctx, "other/b", []byte("x")); err != nil {
		t.Fatal(err)
	}
	got, err := client.List(ctx, "snapshots/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("List = %v, want %v", got, want)
	}
	if fake.ListCalls() < 3 {
		t.Fatalf("List made %d calls, want 3 pages of 2", fake.ListCalls())
	}
}

func TestWrongSecretIsRejected(t *testing.T) {
	client, _ := newFakeClient(t, objectstore.Credentials{AccessKeyID: "test-key", SecretAccessKey: "wrong"})
	if err := client.Put(context.Background(), "k", []byte("v")); err == nil {
		t.Fatal("Put with a wrong secret succeeded")
	}
}

func TestServerErrorIsAnError(t *testing.T) {
	client, fake := newFakeClient(t, testCredentials)
	fake.SetFailing(true)
	if err := client.Put(context.Background(), "k", []byte("v")); err == nil {
		t.Fatal("Put succeeded against a failing server")
	}
	if _, err := client.List(context.Background(), ""); err == nil {
		t.Fatal("List succeeded against a failing server")
	}
}

func TestPutIfAbsentRefusesAnExistingKey(t *testing.T) {
	client, _ := newFakeClient(t, testCredentials)
	ctx := context.Background()
	if err := client.PutIfAbsent(ctx, "restore/generations/1.json", []byte("first")); err != nil {
		t.Fatalf("first PutIfAbsent: %v", err)
	}
	if err := client.PutIfAbsent(ctx, "restore/generations/1.json", []byte("second")); !errors.Is(err, objectstore.ErrExists) {
		t.Fatalf("second PutIfAbsent = %v, want ErrExists", err)
	}
	if got, _ := client.Get(ctx, "restore/generations/1.json"); string(got) != "first" {
		t.Fatalf("after a refused PutIfAbsent the object is %q, want first", got)
	}
}
