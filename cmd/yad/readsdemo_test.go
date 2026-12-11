package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/memstore"
)

func TestReadLatencyDemoTimesEveryPath(t *testing.T) {
	shared := memstore.New()
	var modes []string
	newStore := func(mode string) kv.Store {
		modes = append(modes, mode)
		return shared
	}
	var output bytes.Buffer
	if err := runReadLatencyDemo(newStore, 25, &output); err != nil {
		t.Fatal(err)
	}
	if strings.Join(modes, ",") != ",log,readindex,lease,follower" {
		t.Fatalf("stores opened for %q, want the writer then every path", modes)
	}
	for _, path := range []string{"log", "readindex", "lease", "follower"} {
		if !strings.Contains(output.String(), path+" ") {
			t.Errorf("output lacks a line for %s:\n%s", path, output.String())
		}
	}
	if !strings.Contains(output.String(), "25 reads") {
		t.Errorf("output does not say how many reads were timed:\n%s", output.String())
	}
}
