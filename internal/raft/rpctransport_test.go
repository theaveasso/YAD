package raft

import (
	"context"
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"
)

type silentFirstListener struct {
	listener net.Listener
	server   *rpc.Server

	mu   sync.Mutex
	held []net.Conn
}

func (silent *silentFirstListener) serve() {
	for {
		connection, err := silent.listener.Accept()
		if err != nil {
			return
		}
		silent.mu.Lock()
		first := len(silent.held) == 0
		if first {
			silent.held = append(silent.held, connection)
		}
		silent.mu.Unlock()
		if !first {
			go silent.server.ServeConn(connection)
		}
	}
}

func (silent *silentFirstListener) close() {
	silent.listener.Close()
	silent.mu.Lock()
	defer silent.mu.Unlock()
	for _, connection := range silent.held {
		connection.Close()
	}
}

type answeringHandler struct{}

func (answeringHandler) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	return RequestVoteReply{Term: args.Term, VoteGranted: true}
}

func (answeringHandler) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	return AppendEntriesReply{Term: args.Term, Success: true}
}

func (answeringHandler) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	return InstallSnapshotReply{Term: args.Term}
}

func TestRPCTransportRecoversFromSilentPeer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &raftService{handler: answeringHandler{}}); err != nil {
		t.Fatal(err)
	}
	silent := &silentFirstListener{listener: listener, server: server}
	go silent.serve()
	defer silent.close()

	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	callOnce := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 3})
		return err
	}

	if err := callOnce(); err == nil {
		t.Fatal("the first call went to a peer that never answers, yet it succeeded")
	}
	for attempt := 1; attempt <= 3; attempt++ {
		if err := callOnce(); err == nil {
			return
		}
	}
	t.Fatal("still timing out after 3 more calls: the dead cached connection was never dropped")
}
