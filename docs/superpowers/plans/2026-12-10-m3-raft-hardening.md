# M3: Raft Hardening — Persistence, Snapshots, Fault Injection, Linearizability Checker — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** YAD nodes survive restarts, keep their logs bounded with snapshots, and a linearizability checker proves the replicated store stays correct under dropped/delayed messages, partitions and crashes.

**Architecture:** Raft gains a `Persister` (term, vote, log, snapshot) written atomically before any RPC reply or send that depends on it; an in-memory persister lets tests "crash" and restart nodes. Log indexes become offset by a snapshot (`snapshotIndex`), with an `InstallSnapshot` RPC for followers that fell too far behind. A `FaultyTransport` decorator drops, delays and reorders messages. `kvraft` adds client deduplication and store snapshots. A home-grown linearizability checker (Wing & Gong search with memoization, per-key partitioning) checks histories recorded by concurrent clients while a nemesis partitions and crashes nodes.

**Tech Stack:** Go 1.27, standard library only (`encoding/gob`, `os`, `net/rpc`).

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` (M3 row; "Testing strategy"; "Fault injection fallback"). Raft paper §5.4–5.5 (persistence), §7 (log compaction), Figure 2 and Figure 13 (InstallSnapshot).

**Execution mode (author's decision, same as M2):** **🧑 YOU** steps are written by the author after an ELI5 explanation in chat; the executor prepares files, signatures and failing tests, verifies them against a throwaway reference, then removes it. **🤖 Claude** steps are written by the executor. No explanatory comments in code; descriptive names; no one-letter variables except loop index `i`.

## Global Constraints

- Module `github.com/theaveasso/YAD`, Go 1.27, standard library only. No Porcupine: the checker is written in-repo (ruling: more to learn, and keeps the dependency rule).
- No consensus library (spec anti-goal).
- Raft state is persisted **before** the node replies to an RPC or sends one that depends on it ("persist, then speak").
- File writes for durable state: write `*.tmp`, fsync, rename, fsync dir (same as M1's MANIFEST).
- Every test passes with `go test -race`, and every Raft/kvraft test runs with `-timeout`.
- The checker stress test has a short mode: `go test -short` keeps CI under its current time budget (target: whole suite < 3 min with `-race`).

## Review Focus

1. **A node votes, crashes before its reply is sent, restarts** → it must still refuse a different candidate in that term (Task 1: `TestPersistVoteSurvivesRestart`).
2. **The process dies mid-write of the state file** → on restart the previous complete state is read; a leftover `.tmp` is ignored (Task 1: `TestFilePersisterIgnoresPartialWrite`).
3. **A client's request times out but did commit, and the client retries** → the write takes effect once; a different client's write in between is not overwritten by the retry (Task 5: `TestKVDuplicateRetryAppliedOnce`).
4. **A follower receives an InstallSnapshot older than what it already has** → ignored; its log is not truncated (Task 4: `TestInstallSnapshotStale`).
5. **A follower disconnected while the leader snapshotted past its nextIndex** → after reconnecting it catches up through InstallSnapshot and applies the same data as everyone else (Task 4: `TestSnapshotInstall`).

---

### Task 1: Persistence and restart

**Files:**
- Create: `internal/raft/persister.go`, `internal/raft/persister_test.go`, `internal/raft/persist_test.go`
- Modify: `internal/raft/node.go`, `internal/raft/types.go` (`NewNode` takes a persister), `internal/raft/harness_test.go` (crash/restart), `internal/kvraft/*`, `cmd/yad-server/main.go` (call sites)

**Interfaces:**
- Produces:
  ```go
  type Persister interface {
      ReadState() ([]byte, error)                         // nil, nil when nothing saved yet
      ReadSnapshot() ([]byte, error)
      Save(state []byte, snapshot []byte) error           // snapshot nil = keep the current snapshot
      StateSize() int
  }
  func NewMemoryPersister() *MemoryPersister              // Copy() *MemoryPersister for restart tests
  func NewFilePersister(dir string) (*FilePersister, error) // files: raft-state, raft-snapshot
  func NewNode(config Config, transport Transport, persister Persister, applyCh chan<- ApplyMsg) (*Node, error)
  func (node *Node) persist()         // 🧑 caller holds node.mu; gob(currentTerm, votedFor, log) → persister.Save(state, nil); panics on error
  func (node *Node) readPersist(state []byte) error // 🧑 called once from NewNode
  ```
- Harness adds: `crash(id)` (Stop, Disconnect, keep `persister.Copy()`), `restart(id)` (new Node from the saved persister, Register, Connect, Start; reset `applied[id]`).

- [ ] **Step 1 🤖: `MemoryPersister`, `FilePersister`, signature change at all call sites, harness crash/restart; failing tests.**
  - `TestFilePersisterRoundTrip`, `TestFilePersisterIgnoresPartialWrite` (a garbage `raft-state.tmp` next to a good `raft-state` → good state read).
  - `TestPersistVoteSurvivesRestart` (unit): node votes for 1 in term 5; build a new node from the same persister; it refuses candidate 2 in term 5 and reports term 5.
  - `TestPersistLogSurvivesRestart` (unit): log `[1, 1, 2]` survives.
  - `TestPersistBasic`: 3 nodes, `one` ×1, crash+restart all, `one` → indexes continue; crash+restart leader, `one`.
  - `TestPersistMore`: 5 rounds of crashing 2 random nodes of 5, committing with 3, restarting.
  - `TestFigure8`: 5 nodes, 100 rounds: leader proposes, random crash of the leader after 0–200 ms, restart random crashed nodes while < 3 up; finally restart all and `one(…, 5)`.
- [ ] **Step 2: Run** `go test -race ./internal/raft/ -run "Persist|Figure8" -timeout 300s` → FAIL.
- [ ] **Step 3 🧑: `persist`, `readPersist`, and the calls to `persist()`** everywhere `currentTerm`, `votedFor` or `log` change, before the function replies or releases the lock to send.
- [ ] **Step 4: Run** all raft tests `-count=3` → PASS. **Step 5: Commit** `feat(raft): persistence and restart`.

### Task 2: Fault injection

**Files:**
- Create: `internal/raft/faulty.go`, `internal/raft/faulty_test.go`, `internal/raft/churn_test.go`
- Modify: `internal/raft/harness_test.go` (`setUnreliable(bool)`)

**Interfaces:**
- Produces:
  ```go
  type Faults struct { DropRate float64; MaxDelay time.Duration; LongDelayRate float64; LongDelay time.Duration }
  func NewFaultyTransport(inner Transport, faults Faults, seed uint64) *FaultyTransport // implements Transport
  func (transport *FaultyTransport) SetFaults(faults Faults)
  var Unreliable = Faults{DropRate: 0.1, MaxDelay: 27 * time.Millisecond, LongDelayRate: 0.05, LongDelay: 2 * time.Second}
  ```
  Drop = return `errUnreachable` after a random delay; drops apply to the request **or** the reply (half each), so a handler can run without its reply arriving. Delays reorder messages naturally.

- [ ] **Step 1 🤖: decorator, harness wiring, tests.** `TestFaultyDropRate` (10 000 calls at 0.1 → 800–1200 failures), `TestFaultyReplyLostAfterHandlerRan`; cluster tests `TestUnreliableAgree` (50 concurrent `one` on an unreliable net), `TestFigure8Unreliable` (Figure 8 test on an unreliable net, 1000 proposals), `TestUnreliableChurn` (random crash/restart/disconnect for 5 s while 3 clients propose; then heal and check every committed command is applied identically).
- [ ] **Step 2: Run** `-run "Faulty|Unreliable"` → the fault tests PASS (no new Raft code is needed if M2 is correct). Any failure is a real Raft bug.
- [ ] **Step 3 🧑: fix any Raft bug these tests expose** (the executor explains the failing trace first). If none, this step is empty.
- [ ] **Step 4: Run** all raft tests `-count=3` → PASS. **Step 5: Commit** `feat(raft): fault-injecting transport and churn tests`.

### Task 3: Log indexes relative to a snapshot (refactor, no behavior change)

**Files:**
- Modify: `internal/raft/node.go`, `internal/raft/harness_test.go` (`newUnstartedNode`, `logTerms`)

**Interfaces:**
- Produces (caller holds `node.mu`):
  ```go
  // fields: snapshotIndex, snapshotTerm int; log[0] now holds {Term: snapshotTerm} and stands for snapshotIndex
  func (node *Node) lastLogIndexAndTerm() (index, term int) // unchanged signature
  func (node *Node) termAt(index int) int                   // index in [snapshotIndex, lastIndex]
  func (node *Node) entryAt(index int) LogEntry
  func (node *Node) entriesFrom(index int) []LogEntry       // cloned
  func (node *Node) truncateFrom(index int)                 // drop index and everything after
  ```
  `persist`/`readPersist` also save/load `snapshotIndex`, `snapshotTerm`.

- [ ] **Step 1 🤖: add the helpers; replace every direct `node.log[...]`, `len(node.log)` and `node.log[:x]` in `node.go` with them.** Walk the author through each replaced line in chat (it touches code they wrote in M2).
- [ ] **Step 2: Run** `go test -race ./internal/raft/ -count=3` → PASS, identical behavior. **Step 3: Commit** `refactor(raft): log indexes relative to a snapshot`.

### Task 4: Snapshots in Raft

**Files:**
- Modify: `internal/raft/types.go`, `internal/raft/node.go`, `internal/raft/memnet.go`, `internal/raft/rpctransport.go`, `internal/raft/faulty.go`, test fakes
- Create: `internal/raft/snapshot_test.go`

**Interfaces:**
- Produces:
  ```go
  type InstallSnapshotArgs struct { Term, LeaderID, LastIncludedIndex, LastIncludedTerm int; Data []byte }
  type InstallSnapshotReply struct { Term int }
  // Transport and RPCHandler gain:
  InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error)
  HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply // 🧑
  // ApplyMsg gains: SnapshotValid bool; Snapshot []byte; SnapshotIndex, SnapshotTerm int
  func (node *Node) Snapshot(index int, data []byte) // 🧑: service says "my state includes everything up to index"
  ```
- Rules (Figure 13, simplified, no chunking): `Snapshot` ignores `index <= snapshotIndex` or `index > commitIndex`, trims the log, persists state + snapshot. `HandleInstallSnapshot`: old term → reply; step down/reset timer; `LastIncludedIndex <= commitIndex` → ignore (stale); if the log has an entry at `LastIncludedIndex` with `LastIncludedTerm`, keep entries after it, else discard the whole log; set snapshot fields, `commitIndex = lastApplied = LastIncludedIndex`, persist, then deliver `ApplyMsg{SnapshotValid: true, …}` through the applier.
- 🤖 writes: `replicateTo` sends InstallSnapshot when `nextIndex <= snapshotIndex` (on success `matchIndex = LastIncludedIndex`, `nextIndex = +1`); the applier delivers a pending snapshot before further entries; `NewNode` sets `commitIndex = lastApplied = snapshotIndex` after `readPersist` and delivers the snapshot on start.

- [ ] **Step 1 🤖: plumbing + failing tests.** Harness: every 10 applied entries, a node calls `Snapshot(index, encode(applied so far))`, and on a snapshot ApplyMsg replaces its applied list.
  - Unit: `TestSnapshotTrimsLog`, `TestSnapshotIgnoresOldIndex`, `TestInstallSnapshotStale` (Review Focus #4), `TestInstallSnapshotKeepsMatchingSuffix`, `TestInstallSnapshotDiscardsConflictingLog`.
  - Cluster: `TestSnapshotBasic` (200 commands, persisted state stays < 10 KB), `TestSnapshotInstall` (Review Focus #5: disconnect a follower, commit 100, reconnect → it applies a snapshot then catches up), `TestSnapshotInstallUnreliable`, `TestSnapshotInstallCrash`, `TestSnapshotSurvivesRestart`.
- [ ] **Step 2: Run** `-run "Snapshot"` → FAIL.
- [ ] **Step 3 🧑: `Snapshot` and `HandleInstallSnapshot`** (~25 lines each).
- [ ] **Step 4: Run** all raft tests `-count=3` → PASS. **Step 5: Commit** `feat(raft): snapshots and InstallSnapshot`.

### Task 5: kvraft — duplicate detection, snapshots, restart

**Files:**
- Modify: `internal/kvraft/command.go`, `internal/kvraft/server.go`, `internal/kvraft/server_test.go`
- Create: `internal/kvraft/clerk.go` (in-process client for tests), `internal/kvraft/snapshot.go`

**Interfaces:**
- Produces:
  ```go
  // Command gains: ClientID uint64; Sequence uint64 (RequestID stays, for waiter matching)
  type ServerOptions struct { MaxRaftStateBytes int } // 0 = never snapshot
  func NewServer(node *raft.Node, store kv.Store, applyCh <-chan raft.ApplyMsg, persister raft.Persister, options ServerOptions) *Server
  func (server *Server) isDuplicate(command Command) bool // 🧑 Sequence <= lastSequence[ClientID] for put/delete
  func encodeSnapshot(store kv.Store, lastSequence map[uint64]uint64) ([]byte, error) // scan everything
  func restoreSnapshot(store kv.Store, data []byte) (map[uint64]uint64, error)      // delete all keys, then put
  type Clerk struct
  func NewClerk(servers []*Server) *Clerk       // random ClientID; Sequence++ per request; retries other servers on ErrNotLeader/ErrTimeout
  func (clerk *Clerk) Put(key, value []byte) error
  func (clerk *Clerk) Get(key []byte) ([]byte, error)
  func (clerk *Clerk) Delete(key []byte) error
  ```
  HTTP API and `RemoteStore` send `X-Client-Id` and `X-Sequence` headers.

- [ ] **Step 1 🤖: everything except `isDuplicate`; failing tests.** `TestKVDuplicateRetryAppliedOnce` (Review Focus #3, unit on `applyMessage`: apply client A seq 1 `x=1`, client B seq 1 `x=2`, re-apply A seq 1 → `x` is `2`), `TestKVRestartAll` (crash+restart all 3 servers from their persisters → data still there), `TestKVSnapshotSize` (MaxRaftStateBytes 1000, 500 puts → `StateSize() < 8000` on every node), `TestKVSnapshotRestart`.
- [ ] **Step 2: Run** `go test -race ./internal/kvraft/ -timeout 300s` → FAIL.
- [ ] **Step 3 🧑: `isDuplicate` and the check in `applyMessage`** (~10 lines): a duplicate put/delete is not applied again but its waiter still gets success.
- [ ] **Step 4: Run** `-count=3` → PASS. **Step 5: Commit** `feat(kvraft): duplicate detection and snapshots`.

### Task 6: Linearizability checker

**Files:**
- Create: `internal/linearizability/checker.go`, `internal/linearizability/kvmodel.go`, `internal/linearizability/checker_test.go`

**Interfaces:**
- Produces:
  ```go
  type Operation struct { ClientID int; Input, Output any; Call, Return int64 } // Return = math.MaxInt64 if unknown
  type Model struct {
      Partition func(history []Operation) [][]Operation
      Init      func() any
      Step      func(state, input, output any) (ok bool, newState any)
      Equal     func(stateA, stateB any) bool
  }
  type Result int // Ok | Illegal | Unknown (timed out)
  func Check(model Model, history []Operation, timeout time.Duration) Result
  type KVInput struct { Operation string; Key, Value string } // "put" | "get" | "delete"
  type KVOutput struct { Value string; Found bool }
  var KVModel Model // partitions by key; state = (value, found)
  ```
- Algorithm (🤖): Wing & Gong / Lowe search: sort call/return events; depth-first try every pending op whose call precedes the earliest return; memoize `(set of linearized ops as a bitset, state)`; backtrack. Operations with unknown return never block a return.

- [ ] **Step 1 🤖: checker + failing tests.**
  - `TestCheckSequentialOk`, `TestCheckConcurrentOk` (overlapping put/get either order).
  - `TestCheckStaleReadIllegal`: put x=1 completes, then a later non-overlapping get returns "" → `Illegal`.
  - `TestCheckLostWriteIllegal`, `TestCheckReadOfNeverWrittenValueIllegal`.
  - `TestCheckUnknownPutMayOrMayNotHappen`: a put with unknown return, later gets see either value → `Ok`.
  - `TestCheckLargeHistoryFast`: 5 clients × 200 ops over 10 keys → result in < 2 s.
- [ ] **Step 2: Run** `go test -race ./internal/linearizability/` → FAIL.
- [ ] **Step 3 🧑: `KVModel.Step`** (~15 lines): what a put, get and delete do to `(value, found)`, and whether a get's output is allowed.
- [ ] **Step 4: Run** → PASS. **Step 5: Commit** `feat: linearizability checker`.

### Task 7: The nemesis test (checker under faults)

**Files:**
- Create: `internal/kvraft/linearizable_test.go`

**Interfaces:**
- Consumes: Tasks 1–6 (`crash`/`restart` equivalents for kvraft, `FaultyTransport`, `Clerk`, `linearizability.Check`, `KVModel`).

- [ ] **Step 1 🤖: `TestLinearizableUnderFaults`.** 5 servers, `MaxRaftStateBytes` 1000, unreliable network; 5 clerks loop random put/get/delete over 5 keys, recording `Operation`s with monotonic timestamps (timed-out puts/deletes recorded with unknown return; timed-out gets dropped). A nemesis goroutine every 300–800 ms does one of: random partition, heal, crash a random node, restart crashed nodes. Duration 10 s (2 s with `-short`). Then heal, restart all, wait for quiet, `Check` with 10 s timeout → must be `Ok`. On failure write the history to `t.TempDir()/history.json` and print its path. Also `TestCheckerCatchesBrokenServer`: same harness with reads served from the local store (a deliberately broken flag `unsafeLocalReads`) → `Illegal` within 5 attempts, proving the test can fail.
- [ ] **Step 2: Run** `go test -race ./internal/kvraft/ -run Linearizable -count=5 -timeout 600s` → PASS.
- [ ] **Step 3 🧑: fix whatever it finds** (the executor explains the failing history first). Empty if none.
- [ ] **Step 4: Run** `go test -race -short ./... -timeout 300s` → PASS; CI uses `-short` for this test. **Step 5: Commit** `test(kvraft): linearizability under partitions and crashes`.

### Task 8: Durable server, restart demo, journal and post

**Files:**
- Modify: `cmd/yad-server/main.go` (`FilePersister` in `<dir>/raft`, `--max-raft-state` default 1 MiB), `cmd/yad-server/cluster_test.go`, `.github/workflows/ci.yml` (`-short`), `docker-compose.yml` if needed
- Create: `docs/journal/ch09-hardening.md`

- [ ] **Step 1 🤖: wire the file persister and snapshots into `yad-server`; tests.** `TestClusterRestartFollower` (kill a follower, write 100, restart it on the same dir → it serves the same reads after catching up), `TestClusterRestartAll` (write 100, kill all 3, restart all → all 100 readable).
- [ ] **Step 2: Run** `go test ./cmd/yad-server/ -count=3 -timeout 300s` → PASS.
- [ ] **Step 3 🤖: Docker demo check:** write, `docker compose stop` all, `docker compose start` all → value still there; stop/start one node mid-writes → it rejoins.
- [ ] **Step 4 🧑: journal core ideas** (what "persist, then speak" protects against; what the checker found or proved; one surprise). Claude writes the full journal and Part 4 of the series.
- [ ] **Step 5: Commit + push** `feat: durable Raft, snapshots, linearizability checker (M3)`.

---

## Not in this plan

Membership changes (spec lists them under Replication; moved to the M9+ backlog), chunked snapshot transfer, pre-vote and leader leases, read-index fast reads, Chaos Mesh (M6), snapshots to S3 (M5), scan over the cluster.
