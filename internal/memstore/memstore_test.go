package memstore_test

import (
	"testing"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kv/storetest"
	"github.com/theaveasso/YAD/internal/memstore"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) kv.Store { return memstore.New() })
}
