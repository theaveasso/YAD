package examples

import (
	"context"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestEveryExampleRuns(t *testing.T) {
	lastLines := map[string]*regexp.Regexp{
		"basics":       regexp.MustCompile(`^put, get, delete and scan: ok$`),
		"transactions": regexp.MustCompile(`^\d+ transfers, \d+ retried on conflict, total still 4000$`),
		"batch":        regexp.MustCompile(`^orders per customer over a snapshot at position \d+: alice=12 bob=10 carol=8$`),
		"stream":       regexp.MustCompile(`^the view matches the shard after \d+ changes$`),
	}
	for name, want := range lastLines {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			output, err := exec.CommandContext(ctx, "go", "run", "./"+name).CombinedOutput()
			if err != nil {
				t.Fatalf("go run ./%s: %v\n%s", name, err, output)
			}
			lines := strings.Split(strings.TrimSpace(string(output)), "\n")
			if last := strings.TrimSpace(lines[len(lines)-1]); !want.MatchString(last) {
				t.Fatalf("./%s ended with %q, want a line matching %s\n%s", name, last, want, output)
			}
		})
	}
}
