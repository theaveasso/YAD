package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/theaveasso/YAD/internal/memstore"
)

func TestShellSession(t *testing.T) {
	script := "put user:1 alice\nput user:2 bob\nget user:1\ndel user:2\nget user:2\nscan user: user;\nstats\nexit\n"
	var output bytes.Buffer
	runShell(memstore.New(), strings.NewReader(script), &output)

	text := output.String()
	for _, want := range []string{"alice", "kv: not found", "user:1 = alice", "1 keys", "put   count=2"} {
		if !strings.Contains(text, want) {
			t.Errorf("output missing %q\n--- output ---\n%s", want, text)
		}
	}
}

func TestUnknownEngine(t *testing.T) {
	if _, err := openStore("nope", t.TempDir(), ""); err == nil {
		t.Fatal("openStore(nope) = nil error, want error")
	}
}
