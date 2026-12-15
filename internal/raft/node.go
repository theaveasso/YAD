package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

const tickInterval = 10 * time.Millisecond

type Node struct {
	mu        sync.Mutex
	config    Config
	transport Transport
	persister Persister
	applyCh   chan<- ApplyMsg
	random    *rand.Rand

	currentTerm int
	votedFor    int
	leaderID    int
	log         []LogEntry

	snapshotIndex   int
	snapshotTerm    int
	pendingSnapshot *ApplyMsg

	waitingForLeader bool

	role Role

	commitIndex int
	lastApplied int
	nextIndex   map[int]int
	matchIndex  map[int]int
	lastReply   map[int]time.Time

	ackedSendTime    map[int]time.Time
	peerProtocol     map[int]int
	ackedRound       map[int]uint64
	readRound        uint64
	readRoundStarted time.Time
	readAcks         chan struct{}

	electionDeadline  time.Time
	lastLeaderContact time.Time
	lastHeartbeatSent time.Time

	stopCh   chan struct{}
	stopOnce sync.Once

	replicateNow chan struct{}
	applyNow     chan struct{}

	sendingSnapshot map[int]bool

	persists    int
	persistTime time.Duration
}

type persistentState struct {
	CurrentTerm   int
	VotedFor      int
	Log           []LogEntry
	SnapshotIndex int
	SnapshotTerm  int

	WaitingForLeader bool
}

func NewNode(config Config, transport Transport, persister Persister, applyCh chan<- ApplyMsg) (*Node, error) {
	if err := checkLeaseConfig(config); err != nil {
		return nil, err
	}
	node := &Node{
		config:     config,
		transport:  transport,
		persister:  persister,
		applyCh:    applyCh,
		random:     rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(config.ID))),
		votedFor:   -1,
		leaderID:   -1,
		log:        []LogEntry{{Term: 0}},
		role:       Follower,
		nextIndex:  map[int]int{},
		matchIndex: map[int]int{},
		lastReply:  map[int]time.Time{},

		ackedSendTime: map[int]time.Time{},
		peerProtocol:  map[int]int{},
		ackedRound:    map[int]uint64{},
		stopCh:        make(chan struct{}),
		replicateNow:  make(chan struct{}, 1),
		applyNow:      make(chan struct{}, 1),

		sendingSnapshot: map[int]bool{},
	}
	state, err := persister.ReadState()
	if err != nil {
		return nil, err
	}
	if len(state) > 0 {
		if err := node.readPersist(state); err != nil {
			return nil, err
		}
		node.lastLeaderContact = node.now()
	}
	if node.snapshotIndex > 0 {
		snapshot, err := persister.ReadSnapshot()
		if err != nil {
			return nil, err
		}
		node.commitIndex = node.snapshotIndex
		node.lastApplied = node.snapshotIndex
		node.pendingSnapshot = &ApplyMsg{SnapshotValid: true, Snapshot: snapshot, SnapshotIndex: node.snapshotIndex, SnapshotTerm: node.snapshotTerm}
	}
	node.resetElectionDeadline()
	return node, nil
}

func (node *Node) now() time.Time {
	if node.config.Clock != nil {
		return node.config.Clock()
	}
	return time.Now()
}

func (node *Node) persist() {
	node.save(nil)
}

func (node *Node) persistWithSnapshot(snapshot []byte) {
	node.save(snapshot)
}

func (node *Node) save(snapshot []byte) {
	if node.stopped() {
		return
	}
	var buffer bytes.Buffer
	saved := persistentState{CurrentTerm: node.currentTerm, VotedFor: node.votedFor, Log: node.log, SnapshotIndex: node.snapshotIndex, SnapshotTerm: node.snapshotTerm, WaitingForLeader: node.waitingForLeader}
	if err := gob.NewEncoder(&buffer).Encode(saved); err != nil {
		panic(err)
	}
	started := time.Now()
	if err := node.persister.Save(buffer.Bytes(), snapshot); err != nil {
		panic(err)
	}
	node.persists++
	node.persistTime += time.Since(started)
}

func (node *Node) readPersist(state []byte) error {
	var saved persistentState
	if err := gob.NewDecoder(bytes.NewReader(state)).Decode(&saved); err != nil {
		return err
	}

	node.currentTerm = saved.CurrentTerm
	node.votedFor = saved.VotedFor
	node.log = saved.Log
	node.snapshotIndex = saved.SnapshotIndex
	node.snapshotTerm = saved.SnapshotTerm
	node.waitingForLeader = saved.WaitingForLeader
	return nil
}

func (node *Node) Start() {
	go node.run()
	go node.runApplier()
}

func (node *Node) runApplier() {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-node.stopCh:
			return
		case <-ticker.C:
			node.applyCommitted()
		case <-node.applyNow:
			node.applyCommitted()
		}
	}
}

// Stop ends the node. Once it returns, the node writes nothing more to its persister and answers no RPC
// with a promise, so its owner may close the files.
func (node *Node) Stop() {
	node.stopOnce.Do(func() { close(node.stopCh) })
	node.mu.Lock()
	node.mu.Unlock()
}

func (node *Node) stopped() bool {
	select {
	case <-node.stopCh:
		return true
	default:
		return false
	}
}

func (node *Node) State() (term int, isLeader bool) {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.currentTerm, node.role == Leader
}

func (node *Node) Progress() (commitIndex, lastApplied int) {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.commitIndex, node.lastApplied
}

func (node *Node) LeaderID() int {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.leaderID
}

func (node *Node) run() {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-node.stopCh:
			return
		case <-ticker.C:
			node.tick()
		case <-node.replicateNow:
			node.tick()
		}
	}
}

func (node *Node) tick() {
	node.mu.Lock()
	now := node.now()
	heartbeatDue := node.role == Leader && now.Sub(node.lastHeartbeatSent) >= node.config.HeartbeatInterval
	electionDue := node.role != Leader && !node.waitingForLeader && now.After(node.electionDeadline)
	if heartbeatDue {
		node.lastHeartbeatSent = now
	}
	if node.role == Leader && !node.hasQuorumContact(now) {
		node.stepDownWithoutQuorum()
		heartbeatDue = false
	}
	node.mu.Unlock()

	if heartbeatDue {
		node.sendHeartbeats()
	}
	if electionDue {
		node.startElection()
	}
}

func (node *Node) hasQuorumContact(now time.Time) bool {
	reachable := 1
	for _, peerID := range node.otherPeers() {
		if now.Sub(node.lastReply[peerID]) < node.config.ElectionTimeoutMax {
			reachable++
		}
	}
	return reachable >= node.majority()
}

func (node *Node) stepDownWithoutQuorum() {
	node.role = Follower
	node.leaderID = -1
	node.signalReadAcks()
	node.resetElectionDeadline()
}

func (node *Node) becomeFollower(term int) {
	if term > node.currentTerm {
		node.currentTerm = term
		node.votedFor = -1
		node.leaderID = -1
		node.persist()
	}
	node.role = Follower
	node.signalReadAcks()
}

func (node *Node) resetElectionDeadline() {
	spread := node.config.ElectionTimeoutMax - node.config.ElectionTimeoutMin
	timeout := node.config.ElectionTimeoutMin
	if spread > 0 {
		timeout += time.Duration(node.random.Int64N(int64(spread)))
	}
	node.electionDeadline = node.now().Add(timeout)
}

func (node *Node) lastLogIndexAndTerm() (index, term int) {
	return node.lastIndex(), node.log[len(node.log)-1].Term
}

func (node *Node) lastIndex() int {
	return node.snapshotIndex + len(node.log) - 1
}

func (node *Node) termAt(index int) int {
	return node.log[index-node.snapshotIndex].Term
}

func (node *Node) entryAt(index int) LogEntry {
	return node.log[index-node.snapshotIndex]
}

func (node *Node) entriesFrom(index int) []LogEntry {
	return slices.Clone(node.log[index-node.snapshotIndex:])
}

func (node *Node) truncateFrom(index int) {
	node.log = node.log[:index-node.snapshotIndex]
}

func (node *Node) majority() int {
	return len(node.config.Peers)/2 + 1
}

func (node *Node) otherPeers() []int {
	var others []int
	for _, peerID := range node.config.Peers {
		if peerID != node.config.ID {
			others = append(others, peerID)
		}
	}
	return others
}

func (node *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.stopped() {
		return RequestVoteReply{Term: node.currentTerm}
	}

	if args.PreVote {
		return RequestVoteReply{Term: node.currentTerm, VoteGranted: !node.waitingForLeader && node.grantPreVote(args)}
	}
	if node.role != Leader && node.heardFromLeaderRecently() {
		return RequestVoteReply{Term: node.currentTerm, VoteGranted: false}
	}
	if args.Term > node.currentTerm {
		node.becomeFollower(args.Term)
	}
	if args.Term < node.currentTerm || node.waitingForLeader {
		return RequestVoteReply{Term: node.currentTerm, VoteGranted: false}
	}

	canVote := false
	if node.votedFor == -1 || node.votedFor == args.CandidateID {
		canVote = true
	}

	grant := canVote && node.candidateLogUpToDate(args)
	if grant {
		node.votedFor = args.CandidateID
		node.resetElectionDeadline()
		node.persist()
	}

	return RequestVoteReply{Term: node.currentTerm, VoteGranted: grant}
}

func (node *Node) candidateLogUpToDate(args RequestVoteArgs) bool {
	lastIndex, lastTerm := node.lastLogIndexAndTerm()
	return args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)
}

func (node *Node) heardFromLeaderRecently() bool {
	return !node.config.UnsafeSkipVotePromise && node.now().Sub(node.lastLeaderContact) < node.config.ElectionTimeoutMin
}

func (node *Node) grantPreVote(args RequestVoteArgs) bool {
	if node.role == Leader || node.heardFromLeaderRecently() {
		return false
	}
	return args.Term > node.currentTerm && node.candidateLogUpToDate(args)
}

func (node *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	reply := node.handleAppendEntries(args)
	reply.Protocol = ProtocolLevel
	return reply
}

func (node *Node) handleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.stopped() {
		return AppendEntriesReply{Term: node.currentTerm}
	}

	if args.Term < node.currentTerm {
		return AppendEntriesReply{Term: node.currentTerm}
	}
	node.becomeFollower(args.Term)
	node.resetElectionDeadline()
	node.leaderID = args.LeaderID
	node.lastLeaderContact = node.now()

	if args.PrevLogIndex < node.snapshotIndex {
		alreadyInSnapshot := node.snapshotIndex - args.PrevLogIndex
		if alreadyInSnapshot >= len(args.Entries) {
			node.stopWaitingIfCaughtUp(args)
			return AppendEntriesReply{Term: node.currentTerm, Success: true}
		}
		args.Entries = args.Entries[alreadyInSnapshot:]
		args.PrevLogIndex = node.snapshotIndex
		args.PrevLogTerm = node.snapshotTerm
	}

	lastIndex, _ := node.lastLogIndexAndTerm()
	if args.PrevLogIndex > lastIndex || node.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		return AppendEntriesReply{Term: node.currentTerm}
	}

	logChanged := false
	for offset, entry := range args.Entries {
		pageIndex := args.PrevLogIndex + 1 + offset
		if pageIndex <= node.lastIndex() {
			if node.termAt(pageIndex) == entry.Term {
				continue
			}
			node.truncateFrom(pageIndex)
		}
		node.log = append(node.log, entry)
		logChanged = true
	}
	if logChanged {
		node.persist()
	}

	lastNewIndex := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > node.commitIndex {
		node.commitIndex = min(args.LeaderCommit, lastNewIndex)
		wake(node.applyNow)
	}
	node.stopWaitingIfCaughtUp(args)

	return AppendEntriesReply{Term: node.currentTerm, Success: true}
}

func (node *Node) stopWaitingIfCaughtUp(args AppendEntriesArgs) {
	if !node.waitingForLeader || node.commitIndex < args.LeaderCommit {
		return
	}
	node.waitingForLeader = false
	if node.votedFor == -1 {
		node.votedFor = args.LeaderID
	}
	node.persist()
}

func (node *Node) startElection() {
	node.mu.Lock()
	node.resetElectionDeadline()
	termBefore := node.currentTerm
	lastIndex, lastTerm := node.lastLogIndexAndTerm()
	args := RequestVoteArgs{Term: termBefore + 1, CandidateID: node.config.ID, LastLogIndex: lastIndex, LastLogTerm: lastTerm, PreVote: true}
	peers := node.otherPeers()
	node.mu.Unlock()

	node.requestVotes(args, peers, func() {
		if node.role != Leader && node.currentTerm == termBefore {
			go node.campaign()
		}
	})
}

func (node *Node) campaign() {
	node.mu.Lock()
	if node.role == Leader || node.heardFromLeaderRecently() {
		node.mu.Unlock()
		return
	}
	node.role = Candidate
	node.currentTerm++
	node.votedFor = node.config.ID
	node.resetElectionDeadline()
	electionTerm := node.currentTerm
	lastIndex, lastTerm := node.lastLogIndexAndTerm()
	args := RequestVoteArgs{Term: electionTerm, CandidateID: node.config.ID, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
	peers := node.otherPeers()
	node.persist()
	node.mu.Unlock()

	node.requestVotes(args, peers, func() {
		if node.role == Candidate && node.currentTerm == electionTerm {
			node.becomeLeader()
		}
	})
}

func (node *Node) requestVotes(args RequestVoteArgs, peers []int, onMajority func()) {
	votesReceived := 1
	for _, peerID := range peers {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			reply, err := node.transport.RequestVote(ctx, peerID, args)
			if err != nil {
				return
			}

			node.mu.Lock()
			defer node.mu.Unlock()

			if reply.Term > node.currentTerm {
				node.becomeFollower(reply.Term)
				return
			}
			if !reply.VoteGranted {
				return
			}
			votesReceived++
			if votesReceived == node.majority() {
				onMajority()
			}
		}()
	}
}

func (node *Node) becomeLeader() {
	node.role = Leader
	node.leaderID = node.config.ID
	lastIndex, _ := node.lastLogIndexAndTerm()
	for _, peerID := range node.otherPeers() {
		node.nextIndex[peerID] = lastIndex + 1
		node.matchIndex[peerID] = 0
		node.lastReply[peerID] = node.now()
	}
	node.lastHeartbeatSent = time.Time{}
	node.ackedSendTime = map[int]time.Time{}
	node.ackedRound = map[int]uint64{}
	node.peerProtocol = map[int]int{}
	node.log = append(node.log, LogEntry{Term: node.currentTerm})
	node.persist()
	wake(node.replicateNow)
}

func (node *Node) sendHeartbeats() {
	node.mu.Lock()
	if node.role != Leader {
		node.mu.Unlock()
		return
	}
	peers := node.otherPeers()
	node.mu.Unlock()

	for _, peerID := range peers {
		go node.replicateTo(peerID)
	}
}

func (node *Node) replicateTo(peerID int) {
	for {
		node.mu.Lock()
		if node.role != Leader {
			node.mu.Unlock()
			return
		}
		nextIndex := max(1, min(node.nextIndex[peerID], node.lastIndex()+1))
		if nextIndex <= node.snapshotIndex {
			node.mu.Unlock()
			node.sendSnapshotTo(peerID)
			return
		}
		args := AppendEntriesArgs{
			Term:         node.currentTerm,
			LeaderID:     node.config.ID,
			PrevLogIndex: nextIndex - 1,
			PrevLogTerm:  node.termAt(nextIndex - 1),
			Entries:      node.entriesFrom(nextIndex),
			LeaderCommit: node.commitIndex,
		}
		sent := heartbeatSend{at: node.now(), round: node.readRound}
		node.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), node.config.HeartbeatInterval*2)
		reply, err := node.transport.AppendEntries(ctx, peerID, args)
		cancel()
		if err != nil {
			return
		}

		node.mu.Lock()
		node.handleAppendEntriesReply(peerID, args, reply, sent)
		retry := !reply.Success && node.role == Leader && node.currentTerm == args.Term && node.nextIndex[peerID] < nextIndex
		node.mu.Unlock()
		if !retry {
			return
		}
	}
}

// slowestSnapshotLink is the transfer rate a snapshot is given time for; a slower link never finishes sending one.
const slowestSnapshotLink = 10 << 20

func snapshotSendBudget(heartbeat time.Duration, size int) time.Duration {
	return 4*heartbeat + time.Duration(size)*time.Second/slowestSnapshotLink
}

func (node *Node) sendSnapshotTo(peerID int) {
	node.mu.Lock()
	if node.role != Leader {
		node.mu.Unlock()
		return
	}
	if node.sendingSnapshot[peerID] {
		node.mu.Unlock()
		return
	}
	snapshot, err := node.persister.ReadSnapshot()
	if err != nil {
		node.mu.Unlock()
		return
	}
	node.sendingSnapshot[peerID] = true
	args := InstallSnapshotArgs{
		Term:              node.currentTerm,
		LeaderID:          node.config.ID,
		LastIncludedIndex: node.snapshotIndex,
		LastIncludedTerm:  node.snapshotTerm,
		Data:              snapshot,
	}
	sent := heartbeatSend{at: node.now(), round: node.readRound}
	node.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), snapshotSendBudget(node.config.HeartbeatInterval, len(snapshot)))
	reply, err := node.transport.InstallSnapshot(ctx, peerID, args)
	cancel()

	node.mu.Lock()
	defer node.mu.Unlock()
	delete(node.sendingSnapshot, peerID)
	if err != nil {
		return
	}
	if reply.Term > node.currentTerm {
		node.becomeFollower(reply.Term)
		return
	}
	if node.role != Leader || node.currentTerm != args.Term {
		return
	}
	node.lastReply[peerID] = node.now()
	node.noteAck(peerID, sent)
	node.matchIndex[peerID] = max(node.matchIndex[peerID], args.LastIncludedIndex)
	node.nextIndex[peerID] = node.matchIndex[peerID] + 1
}

// Snapshot replaces the log up to index with data and reports that entry's term.
func (node *Node) Snapshot(index int, data []byte) (term int, taken bool) {
	node.mu.Lock()
	defer node.mu.Unlock()

	if index <= node.snapshotIndex || index > node.commitIndex {
		return 0, false
	}

	newTerm := node.termAt(index)
	kept := node.entriesFrom(index + 1)
	node.log = append([]LogEntry{{Term: newTerm}}, kept...)
	node.snapshotIndex = index
	node.snapshotTerm = newTerm
	node.persistWithSnapshot(data)
	return newTerm, true
}

func (node *Node) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.stopped() {
		return InstallSnapshotReply{Term: node.currentTerm}
	}

	if args.Term < node.currentTerm {
		return InstallSnapshotReply{Term: node.currentTerm}
	}
	node.becomeFollower(args.Term)
	node.resetElectionDeadline()
	node.leaderID = args.LeaderID
	node.lastLeaderContact = node.now()

	if args.LastIncludedIndex <= node.commitIndex {
		return InstallSnapshotReply{Term: node.currentTerm}
	}

	var kept []LogEntry
	if args.LastIncludedIndex <= node.lastIndex() && node.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		kept = node.entriesFrom(args.LastIncludedIndex + 1)
	}
	node.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, kept...)
	node.snapshotIndex = args.LastIncludedIndex
	node.snapshotTerm = args.LastIncludedTerm
	node.commitIndex = args.LastIncludedIndex
	node.lastApplied = args.LastIncludedIndex
	node.persistWithSnapshot(args.Data)
	node.pendingSnapshot = &ApplyMsg{SnapshotValid: true, Snapshot: args.Data, SnapshotIndex: args.LastIncludedIndex, SnapshotTerm: args.LastIncludedTerm}
	wake(node.applyNow)
	return InstallSnapshotReply{Term: node.currentTerm}
}

func (node *Node) handleAppendEntriesReply(peerID int, args AppendEntriesArgs, reply AppendEntriesReply, sent heartbeatSend) {
	if reply.Term > node.currentTerm {
		node.becomeFollower(reply.Term)
		return
	}

	if node.role != Leader || node.currentTerm != args.Term {
		return
	}
	node.lastReply[peerID] = node.now()
	node.noteAck(peerID, sent)
	node.peerProtocol[peerID] = reply.Protocol

	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		node.matchIndex[peerID] = max(node.matchIndex[peerID], matched)
		node.nextIndex[peerID] = node.matchIndex[peerID] + 1
		node.advanceCommitIndex()
		return
	}
	node.nextIndex[peerID] = max(1, node.nextIndex[peerID]-1)
}

func (node *Node) advanceCommitIndex() {
	for candidateIndex := node.lastIndex(); candidateIndex > node.commitIndex; candidateIndex-- {
		if node.termAt(candidateIndex) != node.currentTerm {
			return
		}
		replicas := 1
		for _, peerID := range node.otherPeers() {
			if node.matchIndex[peerID] >= candidateIndex {
				replicas++
			}
		}
		if replicas >= node.majority() {
			node.commitIndex = candidateIndex
			wake(node.applyNow)
			return
		}
	}
}

func (node *Node) applyCommitted() {
	node.mu.Lock()
	var toApply []ApplyMsg
	if node.pendingSnapshot != nil {
		toApply = append(toApply, *node.pendingSnapshot)
		node.pendingSnapshot = nil
	}
	for node.lastApplied < node.commitIndex {
		node.lastApplied++
		toApply = append(toApply, ApplyMsg{Index: node.lastApplied, Command: node.entryAt(node.lastApplied).Command})
	}
	node.mu.Unlock()

	for _, message := range toApply {
		select {
		case node.applyCh <- message:
		case <-node.stopCh:
			return
		}
	}
}

func (node *Node) Propose(command []byte) (index, term int, isLeader bool) {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.role != Leader || node.stopped() {
		return -1, node.currentTerm, false
	}
	node.log = append(node.log, LogEntry{Term: node.currentTerm, Command: command})
	node.lastHeartbeatSent = time.Time{}
	node.persist()
	wake(node.replicateNow)

	return node.lastIndex(), node.currentTerm, true
}

// wake asks a loop to run now instead of at its next tick; a wake already pending covers this one.
func wake(loop chan struct{}) {
	select {
	case loop <- struct{}{}:
	default:
	}
}
