package kvraft

import (
	"time"

	"github.com/theaveasso/YAD/internal/raft"
)

const protocolGateEvery = 200 * time.Millisecond

func (server *Server) currentProtocol() int {
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	return server.state.Protocol
}

func (server *Server) runProtocolGate(stop <-chan struct{}) {
	ticker := time.NewTicker(protocolGateEvery)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		if server.options.holdProtocol || server.currentProtocol() >= raft.ProtocolLevel || !server.node.PeersSpeak(raft.ProtocolLevel) {
			continue
		}
		encoded, err := encodeCommand(Command{Operation: OperationRaiseProtocol, Protocol: raft.ProtocolLevel})
		if err != nil {
			panic(err)
		}
		server.node.Propose(encoded)
	}
}
