package naive_test

import (
	"path/filepath"
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kv/storetest"
	"github.com/theaveasso/YAD/internal/naive"
)

func openIn(t *testing.T, dir string) kv.Store {
	t.Helper()
	store, err := naive.Open(filepath.Join(dir, "naive.log"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return store
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) kv.Store { return openIn(t, t.TempDir()) })
}

func TestPersistence(t *testing.T) {
	storetest.RunPersistent(t, openIn)
}
