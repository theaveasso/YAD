# M9b: ReadIndex, leader leases and follower reads — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [x]`) syntax. Ledger: `.superpowers/sdd/2026-12-11-m9b-follower-reads/progress.md`.

**Goal:** linearizable reads that don't write a Raft log entry. The leader confirms it is still leader with one heartbeat round (ReadIndex), or skips even that while it holds a lease from a majority's heartbeat acks. A follower serves a linearizable read by asking the leader for its ReadIndex and waiting until it has applied that far. M8 snapshot reads and M9a feed reads can be served by any replica at a position at or below its applied clock. A client picks the path with `?read=log|readindex|lease|follower`.

**Architecture:** Raft gets an injectable clock, a vote promise (a node that heard from a leader less than `ElectionTimeoutMin` ago grants no vote and no pre-vote, and doesn't take the candidate's term), a per-peer "send time of the last acked heartbeat" that gives the leader a lease, a heartbeat **round** counter that confirms leadership for ReadIndex, and one new RPC (`ReadIndex`, follower → leader) on the existing `Transport`. kvraft keeps its own applied index (moved under `stateMu` by `applyMessage` and `installSnapshot`) and a broadcast channel; a read waits until applied ≥ the read index, then checks `serves(shard)` and reads under one `RLock`.

**Tech stack:** Go 1.27 standard library. No new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` — M9 scope ("M9b follower reads with leases"; DDIA ch 9 linearizability, ch 8 unreliable clocks and process pauses; Raft thesis §6.4).

## Global constraints

- Standard library only. Descriptive names, no one-letter variables (except `t`), no comment blocks.
- Every earlier guarantee stays: linearizable plain ops under faults, shards move live, wiped node restores from S3, transactions keep the bank invariant, the change feed is gap-free.
- `go test -race -short -timeout 300s ./...` stays green (kvraft is at 123 s): one mixed-path nemesis test, not one per path; no new op-count floors.

## Review focus

- A lease is only as safe as the vote promise: a follower that acked a heartbeat sent at T grants no vote (real or pre-vote) and doesn't adopt a candidate's term before T + `ElectionTimeoutMin` on its clock; the candidate re-checks before voting for itself; a restarted node with persisted state starts as "just heard from a leader" (Task 1 `TestNoVoteWithinTheLeaseWindow`, `TestRestartedNodeKeepsTheVotePromise`).
- The lease is anchored at the **send** time of the acked AppendEntries, cleared on every election, and requires a commit in the current term (Task 2 `TestLeaseAnchorsAtSendTime`, `TestNewLeaderHasNoLeaseUntilItCommits`).
- ReadIndex counts acks by round, not by time, so it is safe under any clock (Task 3 `TestReadIndexNeedsAQuorumRound`; Task 6 drift test arm 2).
- Waiting on the kvraft applied index, never on `node.Progress()` (which runs ahead of the state machine) (Task 4 `TestEveryReadPathSeesTheLastWrite`: a follower read right after a write must see it).
- Forwarded follower reads are answered where they land, not bounced to the leader (Task 5 `TestFollowerReadsSpreadAcrossReplicas`).

## Decisions

| # | Decision | Why / cost if wrong |
|---|---|---|
| 1 | **Vote promise always on** (not only with leases): within `ElectionTimeoutMin` of hearing from a leader a node ignores RequestVote (no term change, no grant), pre-vote or real; the candidate re-checks it before `campaign`; a node booting with persisted state sets `lastLeaderContact = now`. | Raft thesis §4.2.3 / §6.4.1. Without the real-vote gate a node can grant a pre-vote, ack a late heartbeat (counted in the lease), then grant the real vote. Cost: a restarted node waits 150 ms before voting; elections after a leader crash are unchanged (followers stopped hearing from it anyway). |
| 2 | **Lease = `ElectionTimeoutMin − MaxClockDrift`**, anchored at the send time of the newest acked AppendEntries/InstallSnapshot of the majority (self counts as "now"); held only while `role == Leader` in the same term and the commit index is in the current term. `NewNode` refuses `MaxClockDrift ≥ ElectionTimeoutMin` with leases on. Defaults: `LeaseReads: true`, `MaxClockDrift: 50 ms` (lease 100 ms, heartbeats every 50 ms). | Followers measure the same window from receipt (≥ send). The drift margin must cover how much faster the leader's clock can run than a follower's over 150 ms, and process pauses between the lease check and the read (the read re-checks the lease after reading, see 5). Cost: a 100 ms lease with 50 ms heartbeats lapses when one ack is slow, and the read falls back to ReadIndex. |
| 3 | **ReadIndex by rounds:** `readRound` increments per request; each AppendEntries remembers the round it was built in; a reply in the same term (success or not) acks that round. Ready when a majority (self included) acked ≥ the request's round. Index = commit index read **before** the round. Not ready if the commit index's term isn't the current term → `ErrLeaderNotReady`, and kvraft falls back to the log path (which commits a current-term entry). | No timestamps: correct under any clock skew. No election no-op (would shift every log index in the Raft tests and send empty entries to shardctrl). Cost: right after an election the first read goes through the log. One heartbeat broadcast per ReadIndex call (no batching). |
| 4 | **Follower ReadIndex is a Raft RPC** (`Transport.ReadIndex(ctx, peer, ReadIndexArgs) (ReadIndexReply, error)`; leader runs the round with an `ElectionTimeoutMax` budget). | Partitions, drops and delays of the test transports apply to it. Cost: one more method on every transport. |
| 5 | **kvraft read paths** (`Command.Read`): `log` (old: a Get entry), `readindex` (leader only; 421 elsewhere), `lease` (leader; lease held → commit index; else ReadIndex), `follower` (any replica of the owning group: leader → ReadIndex, follower → asks the leader). Every path then waits for the **kvraft applied index** ≥ index (≤ 2 s), and checks `serves(shard)` + reads under one `stateMu.RLock`. A lease read re-checks the lease (same term) after reading; if it lapsed, it does ReadIndex instead. Empty `read` = `lease`. Bad value → 400. | Lease → readindex fallback means `lease` is always safe to ask for. Re-check closes a pause between check and read; a pause after the read only delays the answer (still linearizable). |
| 6 | **Snapshot reads (`?snapshot=S`), `changes`, `changes-snapshot` with `read=follower`** are served by any replica of the owner at S ≤ its applied clock: if S is ahead, wait up to 1 s on the applied signal, then 503. `latest` (changes-snapshot without `at`) is the follower's clock. Default stays leader. `hold-snapshot` stays in the log. | Versions and events at or below the applied clock never change (M8/M9a). A lagging follower answers a correct, older prefix. Cost: a consumer on a partitioned follower stalls until the router retries elsewhere (409/503). |
| 7 | **Routing:** `read=follower` → if this replica is in the owning group, answer locally; else forward to the owning group's servers round-robin (not the leader hint). A forwarded request runs locally (hop guard unchanged); 421 from a follower that knows no leader → next server. | Spreads reads over the 3 pods of a group; the NodePort already spreads client connections over all pods. |
| 8 | **Negative control (test-only):** `followerReadsSkipReadIndex` — a follower read skips asking the leader and serves its applied state. The nemesis checker must find an illegal history. | Disables exactly one step of the new path. |
| 9 | **Drift test** (`TestLeaseReadIsStaleWhenTheClockLies`): 3 replicas, leader with an injectable clock; take a lease, **freeze** the leader's clock, partition it, new leader writes; arm 1 (lease): old leader returns the old value; arm 2 (readindex): the read fails, no value; arm 3 (honest clock, lease): no stale value. | Shows exactly what the drift bound buys. |
| 10 | **Metrics:** `yad_reads_total{group,operation,path}` (counted in `Server` where the read is served; path `log/readindex/lease/follower` for gets, `leader/follower` for snapshot/feed reads), `yad_read_duration_seconds{group,path}` (gets, served side), `yad_raft_lease_held{group}`. Dashboard: "Reads per second by path", "Read latency p99 by path", "Leader lease held". | |
| 11 | **Config:** `raft.Config{LeaseReads, MaxClockDrift, Clock}`; server flags `--lease-reads` (default true), `--max-clock-drift` (default 50ms); chart values `leaseReads`, `maxClockDrift`. Clients: `RemoteStore.ReadMode`, `Clerk.ReadMode`, CLI `--read`. | Turning leases off = ReadIndex only. Helm args change → proven from zero. |
| 12 | **No snapshot format change** (nothing new in the state machine's persisted state). | Rolling upgrade works. |
| 13 | **A follower persists on AppendEntries only when its log changed** (found while measuring: every empty heartbeat was an fsync, so a ReadIndex round cost ~40 ms on kind). | Term and vote changes are saved where they happen; the commit index is volatile. `TestHeartbeatWithNothingNewWritesNothingToDisk`. |

## Tasks

### Task 1: injectable clock and the vote promise
**Files:** `internal/raft/types.go` (`Config.Clock func() time.Time`, `LeaseReads`, `MaxClockDrift`), `node.go` (`node.now()`, gate in `HandleRequestVote`, re-check before `campaign`, boot contact), test `lease_test.go`.
- [x] Tests: `TestNoVoteWithinTheLeaseWindow` (a follower that just got AppendEntries refuses a real vote with a higher term and keeps its term); `TestRestartedNodeKeepsTheVotePromise`; all existing raft tests still pass. FAIL → implement → PASS. Commit.

### Task 2: leader lease
**Files:** `node.go` (`ackedSendTime map[int]time.Time`, cleared in `becomeLeader`; `LeaseRead() (index, term int, held bool)`, `LeaseHeld(term int) bool`, `LeaseHeldNow() bool`), `NewNode` refuses drift ≥ min.
- [x] Tests: `TestLeaseAnchorsAtSendTime` (fake clock: lease expiry = send time + min − drift); `TestNewLeaderHasNoLeaseUntilItCommits`; `TestLeaseLapsesWithoutAcks` (partitioned leader loses it after the lease); `TestLeaseOffNeverHeld`; bad drift config refused. Commit.

### Task 3: ReadIndex (leader + follower RPC)
**Files:** `types.go` (`ReadIndexArgs`, `ReadIndexReply`, `Transport.ReadIndex`, `RPCHandler.HandleReadIndex`), `node.go` or new `readindex.go` (`ReadIndex(ctx) (int, error)`, `ErrNotLeader`, `ErrNoLeader`, `ErrLeaderNotReady`), `memnet.go`, `faulty.go`, `rpctransport.go`, test fakes.
- [x] Tests: `TestReadIndexNeedsAQuorumRound` (partitioned leader: error within the budget; healthy: index ≥ last commit); `TestReadIndexNotReadyBeforeACurrentTermCommit`; `TestFollowerReadIndexAsksTheLeader`; `TestReadIndexOverRPC`. Commit.

### Task 4: kvraft read paths
**Files:** new `internal/kvraft/reads.go` (applied index + signal, `readGet`, path selection, fallback), `server.go` (`Execute` routes gets/snapshot/feed reads by `Command.Read`; `ServerOptions.followerReadsSkipReadIndex`), `command.go` (`Read string`), `clerk.go` (`ReadMode`), `httpapi.go` (`?read=`).
- [x] Tests: `TestEveryReadPathSeesTheLastWrite` (each mode, on leader and followers); `TestLeaseReadFallsBackToReadIndex`; `TestFirstReadAfterElectionGoesThroughTheLog`; `TestFollowerSnapshotReadWaitsForItsClock`; bad `read=` → 400. Commit.

### Task 5: routing, HTTP client, metrics
**Files:** `router.go`, `forward.go`, `remote.go` (`ReadMode` appended as `read=`), `feedclient.go`, `httpapi.go` metrics, `cmd/yad` `--read`.
- [x] Tests: `TestFollowerReadsSpreadAcrossReplicas` (HTTP cluster, many follower gets through one address: `yad_reads_total{path="follower"}` > 0 on both followers); `TestReadMetrics` (paths, histogram, lease gauge); `TestChangesFromAFollower`. Commit.

### Task 6: safety tests
**Files:** new `internal/kvraft/reads_faults_test.go`, `linearizable_test.go`, `sharded_test.go`.
- [x] `TestLinearizableOnEveryReadPathUnderFaults` (M3 nemesis, unreliable transport, a leader killer; each get picks a random path, follower reads on a random replica; log per-path counts; checker ok). `TestCheckerCatchesFollowerReadsWithoutReadIndex`. `TestLeaseReadIsStaleWhenTheClockLies` (3 arms). `TestShardedLinearizableUnderMigration`: its 4 clients use log / readindex / lease / follower. Commit.

### Task 7: server flags, chart, dashboard, e2e
**Files:** `cmd/yad-server/main.go`, `controller.go`, `deploy/helm/yad/values.yaml`, `templates/statefulset*.yaml`, `dashboards/yad.json`, new `deploy/e2e/reads_test.go`.
- [x] `TestE2EReadsSpreadAcrossPodsUnderChaos`: through 127.0.0.1:8080, writers and readers on every path, a leader pod deleted mid-run, checker ok; every data pod of the key's group served follower reads (from `/metrics` via kubectl exec). `TestE2EReadLatencyByPath`: sequential gets per path, p50/p99 logged. Commit.

### Task 8: proof from zero
- [x] `make down`, `make up` (timed), `go test -tags e2e -count=1 -v -timeout 40m ./deploy/e2e` → all PASS.

### Task 9: docs
- [x] README section, journal `docs/journal/ch-m9b-follower-reads.md`, SVG (lease timeline), post draft (part 12).
