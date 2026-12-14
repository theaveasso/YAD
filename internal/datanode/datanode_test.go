package datanode

import (
	"errors"
	"net"
	"os"
	"testing"

	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/raft"
)

func TestAFailedPrepareLeavesNothingOpen(t *testing.T) {
	directory := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	errRestore := errors.New("restore failed")
	_, err = Start(Config{
		ID:            0,
		Group:         1,
		RaftAddresses: map[int]string{0: listener.Addr().String()},
		HTTPAddresses: map[int]string{0: "127.0.0.1:1"},
		RaftListener:  listener,
		DataDir:       directory,
		DefaultRead:   kvraft.ReadIndexed,
		MinIsolation:  kvraft.IsolationSnapshot,
		Prepare: func(persister raft.Persister, options *kvraft.ServerOptions) error {
			return errRestore
		},
	})
	if !errors.Is(err, errRestore) {
		t.Fatalf("Start = %v, want the Prepare error", err)
	}
	if err := os.RemoveAll(directory); err != nil {
		t.Fatalf("the data directory is still in use after a failed Start: %v", err)
	}
}
