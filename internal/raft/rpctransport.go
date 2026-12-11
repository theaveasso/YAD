package raft

import (
	"context"
	"net"
	"net/rpc"
	"sync"
	"time"
)

type raftService struct {
	handler RPCHandler
}

func (service *raftService) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	*reply = service.handler.HandleRequestVote(args)
	return nil
}

func (service *raftService) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	*reply = service.handler.HandleAppendEntries(args)
	return nil
}

func (service *raftService) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	*reply = service.handler.HandleInstallSnapshot(args)
	return nil
}

func (service *raftService) ReadIndex(args ReadIndexArgs, reply *ReadIndexReply) error {
	*reply = service.handler.HandleReadIndex(args)
	return nil
}

func ServeRPC(listener net.Listener, handler RPCHandler) {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &raftService{handler: handler}); err != nil {
		panic(err)
	}
	server.Accept(listener)
}

type RPCTransport struct {
	addresses    map[int]string
	silenceLimit time.Duration

	mu        sync.Mutex
	clients   map[int]*rpc.Client
	lastHeard map[int]time.Time
}

func NewRPCTransport(addresses map[int]string) *RPCTransport {
	return &RPCTransport{addresses: addresses, silenceLimit: 2 * time.Second, clients: map[int]*rpc.Client{}, lastHeard: map[int]time.Time{}}
}

func (transport *RPCTransport) client(ctx context.Context, peerID int) (*rpc.Client, error) {
	transport.mu.Lock()
	cached := transport.clients[peerID]
	transport.mu.Unlock()
	if cached != nil {
		return cached, nil
	}

	dialer := net.Dialer{Timeout: 200 * time.Millisecond}
	connection, err := dialer.DialContext(ctx, "tcp", transport.addresses[peerID])
	if err != nil {
		return nil, err
	}
	fresh := rpc.NewClient(connection)

	transport.mu.Lock()
	defer transport.mu.Unlock()
	if existing := transport.clients[peerID]; existing != nil {
		fresh.Close()
		return existing, nil
	}
	transport.clients[peerID] = fresh
	transport.lastHeard[peerID] = time.Now()
	return fresh, nil
}

func (transport *RPCTransport) forget(peerID int, broken *rpc.Client) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if transport.clients[peerID] == broken {
		delete(transport.clients, peerID)
		broken.Close()
	}
}

func (transport *RPCTransport) heardFrom(peerID int) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.lastHeard[peerID] = time.Now()
}

func (transport *RPCTransport) silentTooLong(peerID int) bool {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	return time.Since(transport.lastHeard[peerID]) > transport.silenceLimit
}

func (transport *RPCTransport) call(ctx context.Context, peerID int, method string, args, reply any) error {
	client, err := transport.client(ctx, peerID)
	if err != nil {
		return err
	}
	pending := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		go transport.noteLateReply(peerID, pending)
		if transport.silentTooLong(peerID) {
			transport.forget(peerID, client)
		}
		return ctx.Err()
	case finished := <-pending.Done:
		if finished.Error != nil {
			transport.forget(peerID, client)
			return finished.Error
		}
		transport.heardFrom(peerID)
		return nil
	}
}

func (transport *RPCTransport) noteLateReply(peerID int, pending *rpc.Call) {
	if finished := <-pending.Done; finished.Error == nil {
		transport.heardFrom(peerID)
	}
}

func (transport *RPCTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	err := transport.call(ctx, peerID, "Raft.RequestVote", args, &reply)
	return reply, err
}

func (transport *RPCTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	err := transport.call(ctx, peerID, "Raft.AppendEntries", args, &reply)
	return reply, err
}

func (transport *RPCTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	var reply InstallSnapshotReply
	err := transport.call(ctx, peerID, "Raft.InstallSnapshot", args, &reply)
	return reply, err
}

func (transport *RPCTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	var reply ReadIndexReply
	err := transport.call(ctx, peerID, "Raft.ReadIndex", args, &reply)
	return reply, err
}
