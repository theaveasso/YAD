package kvraft

import (
	"os"
	"testing"
	"time"
)

func slowdown() time.Duration {
	if raceEnabled || os.Getenv("CI") != "" {
		return 3
	}
	return 1
}

func skipFaultRunWhenShort(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("a timing-sensitive fault run: CI's heavy job runs it without -short and without -race")
	}
}
