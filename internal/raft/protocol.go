package raft

// ProtocolLevel is what this build understands in the log (1: commits may carry read ranges; 2: backup freezes); followers send it in every AppendEntries reply.
const ProtocolLevel = 2

// PeersSpeak reports whether this node leads and every other peer has answered an AppendEntries of this term with at least level.
func (node *Node) PeersSpeak(level int) bool {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.role != Leader {
		return false
	}
	for _, peerID := range node.otherPeers() {
		if protocol, answered := node.peerProtocol[peerID]; !answered || protocol < level {
			return false
		}
	}
	return true
}
