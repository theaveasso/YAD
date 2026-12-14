package raft

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/rpc"
	"os"
	"sync"
	"sync/atomic"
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

func (answeringHandler) HandleReadIndex(args ReadIndexArgs) ReadIndexReply {
	return ReadIndexReply{Term: args.Term}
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
	transport.silenceLimit = 150 * time.Millisecond
	callOnce := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 3})
		return err
	}

	if err := callOnce(); err == nil {
		t.Fatal("the first call went to a peer that never answers, yet it succeeded")
	}
	for attempt := 1; attempt <= 5; attempt++ {
		if err := callOnce(); err == nil {
			return
		}
	}
	t.Fatal("still timing out after 5 more calls: the dead cached connection was never dropped")
}

type slowFirstAppend struct {
	answeringHandler
	calls atomic.Int32
}

func (slow *slowFirstAppend) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	if slow.calls.Add(1) == 1 {
		time.Sleep(250 * time.Millisecond)
	}
	return AppendEntriesReply{Term: args.Term, Success: true}
}

type countingListener struct {
	net.Listener
	accepted atomic.Int32
}

func (counting *countingListener) Accept() (net.Conn, error) {
	connection, err := counting.Listener.Accept()
	if err == nil {
		counting.accepted.Add(1)
	}
	return connection, err
}

func TestRPCTransportKeepsTheConnectionToASlowButAlivePeer(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: inner}
	defer listener.Close()
	go ServeRPC(listener, &slowFirstAppend{})

	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	call := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 3})
		return err
	}
	if err := call(100 * time.Millisecond); err == nil {
		t.Fatal("the first call takes 250 ms on the peer; a 100 ms call should time out")
	}
	if err := call(time.Second); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if count := listener.accepted.Load(); count != 1 {
		t.Fatalf("the peer saw %d connections, want 1: a slow answer must not cost the connection (a big AppendEntries or InstallSnapshot would be cut off mid-transfer)", count)
	}
}

type alwaysSlowAppend struct {
	answeringHandler
}

func (alwaysSlowAppend) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	time.Sleep(150 * time.Millisecond)
	return AppendEntriesReply{Term: args.Term, Success: true}
}

func TestRPCTransportCountsLateRepliesAsHeard(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: inner}
	defer listener.Close()
	go ServeRPC(listener, alwaysSlowAppend{})

	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	transport.silenceLimit = time.Second
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 3})
		cancel()
	}
	if count := listener.accepted.Load(); count != 1 {
		t.Fatalf("the peer saw %d connections, want 1: it answers every call, only 50 ms after the caller stopped waiting", count)
	}
}

func TestALateReplyIsNotReadAfterTheCallerGaveUp(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go ServeRPC(listener, alwaysSlowAppend{})

	transport := NewRPCTransport(map[int]string{1: listener.Addr().String()})
	for range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		reply, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 3})
		cancel()
		if err == nil {
			t.Fatal("AppendEntries answered before the slow peer did")
		}
		if reply != (AppendEntriesReply{}) {
			t.Fatalf("a call that gave up returned %+v, want the zero reply", reply)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestClosingTheListenerEndsServeRPCQuietly(t *testing.T) {
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		ServeRPC(listener, answeringHandler{})
		close(served)
	}()
	listener.Close()
	select {
	case <-served:
	case <-time.After(2 * time.Second):
		t.Fatal("ServeRPC kept running after its listener closed")
	}
	if logged.Len() > 0 {
		t.Fatalf("closing the listener logged %q, want nothing: it is how a node shuts down", logged.String())
	}
}

type failsOnceListener struct {
	net.Listener
	failed atomic.Bool
}

func (listener *failsOnceListener) Accept() (net.Conn, error) {
	if listener.failed.CompareAndSwap(false, true) {
		return nil, errors.New("accept: too many open files")
	}
	return listener.Listener.Accept()
}

func TestServeRPCKeepsServingAfterAFailedAccept(t *testing.T) {
	log.SetOutput(io.Discard)
	defer log.SetOutput(os.Stderr)
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer inner.Close()
	go ServeRPC(&failsOnceListener{Listener: inner}, answeringHandler{})

	transport := NewRPCTransport(map[int]string{1: inner.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := transport.AppendEntries(ctx, 1, AppendEntriesArgs{Term: 1}); err != nil {
		t.Fatalf("after one failed accept the node stopped serving peers: %v", err)
	}
}
