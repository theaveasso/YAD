package client

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/theaveasso/YAD/local"
)

var testAddresses string

func TestMain(suite *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	cluster, err := local.Start(ctx, local.Options{})
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "local.Start:", err)
		os.Exit(1)
	}
	testAddresses = cluster.Addresses()
	code := suite.Run()
	cluster.Close()
	os.Exit(code)
}

func dial(t *testing.T) *Client {
	t.Helper()
	client, err := Dial(testAddresses)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestPutGetDelete(t *testing.T) {
	client, ctx := dial(t), context.Background()
	if err := client.Put(ctx, "color", []byte("blue")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if value, err := client.Get(ctx, "color"); err != nil || string(value) != "blue" {
		t.Fatalf("Get = %q, %v; want blue", value, err)
	}
	if err := client.Delete(ctx, "color"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := client.Get(ctx, "color"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
	}
}

func TestKeysWithAwkwardCharactersRoundTrip(t *testing.T) {
	client, ctx := dial(t), context.Background()
	for _, key := range []string{"a/b", "with space", "100%", "{x}y", "ключ", "a?b=c&d", "#hash", ".", "..", "...", "a/../b"} {
		if err := client.Put(ctx, key, []byte("value of "+key)); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		if value, err := client.Get(ctx, key); err != nil || string(value) != "value of "+key {
			t.Fatalf("Get(%q) = %q, %v", key, value, err)
		}
		if err := client.Delete(ctx, key); err != nil {
			t.Fatalf("Delete(%q): %v", key, err)
		}
		if _, err := client.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%q) after Delete = %v, want ErrNotFound", key, err)
		}
	}
}

func TestScanReturnsTheTaggedPrefixInOrder(t *testing.T) {
	client, ctx := dial(t), context.Background()
	for _, id := range []string{"3", "1", "5", "2", "4"} {
		if err := client.Put(ctx, "{shop}order/"+id, []byte("order "+id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Put(ctx, "{shop}user/1", []byte("alice")); err != nil {
		t.Fatal(err)
	}
	pairs, err := client.Scan(ctx, "{shop}order/", 10)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	var keys []string
	for _, pair := range pairs {
		keys = append(keys, pair.Key)
	}
	want := []string{"{shop}order/1", "{shop}order/2", "{shop}order/3", "{shop}order/4", "{shop}order/5"}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Fatalf("Scan({shop}order/) keys = %v, want %v", keys, want)
	}
	if string(pairs[0].Value) != "order 1" {
		t.Fatalf("first value = %q, want order 1", pairs[0].Value)
	}
}

func TestScanWithoutATagIsRefused(t *testing.T) {
	client := dial(t)
	for _, prefix := range []string{"order/", "", "{unclosed", "{}empty"} {
		if _, err := client.Scan(context.Background(), prefix, 10); !errors.Is(err, ErrNeedsTag) {
			t.Errorf("Scan(%q) = %v, want ErrNeedsTag", prefix, err)
		}
	}
}

func TestCancelledContextReturnsPromptly(t *testing.T) {
	client := dial(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started := time.Now()
	if _, err := client.Get(ctx, "color"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get with a cancelled context = %v, want context.Canceled", err)
	}
	if waited := time.Since(started); waited > 100*time.Millisecond {
		t.Fatalf("Get with a cancelled context took %v", waited)
	}
}

func TestDialNeedsAnAddress(t *testing.T) {
	if _, err := Dial(" , "); err == nil {
		t.Fatal("Dial with no address succeeded")
	}
}
