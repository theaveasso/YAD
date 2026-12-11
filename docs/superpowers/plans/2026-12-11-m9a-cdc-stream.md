# M9a: change data capture (CDC) stream — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [ ]`) syntax. Ledger: `.superpowers/sdd/2026-12-11-m9a-cdc-stream/progress.md`.

**Goal:** every committed write (plain put/delete, and each transaction commit as one event with all its writes) appears in an ordered, gap-free change feed per shard. A consumer reads from a position, resumes after a disconnect without loss or duplicates, and, when its position is older than the feed keeps, gets a clear "resync" answer and a consistent snapshot to restart from. The feed survives leader changes, restarts, Raft snapshots and shard moves. A demo consumer builds a derived view (a count per status) from the stream.

**Architecture:** the shard clock from M8 is already a dense, per-shard, replicated counter: every applied write bumps it by exactly one, a transaction's writes share one timestamp, and the clock moves with the shard. So the **position of an event is its commit timestamp**, and "gap-free" means "the next event is position + 1". Each applied write also stores one **feed entry** `feedKey(shard, ts) -> event` in a separate, timestamp-ordered keyspace, written in the same LSM batch as the versions. The feed's oldest kept position (`FeedFloor`) lives in the shard's transaction state, so it travels in Raft snapshots and shard moves with everything else. Consumers long-poll the shard owner's leader (`GET /changes/{shard}?after=T`), which answers from its applied state without a log entry (like M8 snapshot reads: entries at or below the clock never change). Old entries are trimmed through the log, never below the version watermark, so "snapshot at T, then stream after T" always works.

**Tech stack:** Go 1.27 standard library. No new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` — M9 scope ("M9a CDC stream", DDIA ch 11: change data capture, log-based message brokers, consumer offsets); Goals 2 (written by hand) and 3 (proven, not claimed).

## Global constraints

- Standard library only. Descriptive names, no one-letter variables (except `t`), no comment blocks.
- Every earlier guarantee stays: linearizable plain ops under faults, shards move live, wiped node restores from S3, transactions keep the bank invariant.
- `go test -race -short -timeout 300s ./...` stays green; new in-process tests assert on gaps, order and equality, not op-count floors.

## Review focus

- A consumer never silently skips an event: the server refuses a read whose first entry isn't `after+1` (Task 2 `TestChangesRefuseAHoleInTheFeed`), and the fault test checks every event is `position+1`.
- A feed read never returns entries above the applied clock (replay over a store that is ahead, M8 review fix) (Task 2 `TestChangesStopAtTheClock`).
- The feed moves with the shard (Task 3 `TestFeedMovesWithTheShard`; fault test negative control `dropMovedFeed`).
- A trimmed position answers 410 "resync", and resync = snapshot at T + stream after T loses nothing (Task 4 `TestConsumerResyncsAfterTrim`).
- Long-polls never hold `stateMu` while waiting and fit the router's 2 s budget.

## Decisions

| # | Decision | Why / cost if wrong |
|---|---|---|
| 1 | **Position = the shard's commit timestamp** (M8 clock). One event per timestamp: a plain put/delete, or a whole transaction commit. | The clock is dense, deterministic and moves with the shard; the Raft index doesn't survive a move (M7/M8 rulings). Cost: positions of different shards aren't comparable, so "all shards" is 12 independent cursors with no cross-shard order. |
| 2 | **Feed entries in their own keyspace:** key `uint16(0x8000+shard) | uint64 ts` (big-endian, oldest first), value = event (origin byte 1 = write, 2 = transaction; then per write: uvarint key length, key, kind byte 1 value / 2 tombstone, uvarint value length, value). Written by `writeVersions` in the same `WriteBatch` as the versions. | Outside every `shardRange`, so the vacuum (which parses version keys) never sees them; one seek finds position T. Same batch = a version without its event (or the reverse) can't exist on disk. Cost: every write is stored twice while it is in the feed; snapshots, S3 and shard moves carry the feed. |
| 3 | **`FeedFloor` in `shardTxnState`:** entries with ts ≤ floor are gone. A read `after < floor` → `ErrFeedTrimmed` (HTTP 410, body names it). | Moves with the shard and is in every snapshot for free (M8 decision 10). |
| 4 | **Trimming through the log:** leader samples clocks once a second; proposes `trim-feed` with, per shard, the clock seen `ChangeRetention` ago (default **2 min**). Apply: for served shards only (not pulling/handoff), `floor = min(proposed, Watermark, floor + 1024)`, deleting exactly the keys `feedKey(shard, oldFloor+1 .. floor)`. Leader re-proposes every tick while behind. | Deterministic (every replica keeps the same feed). Floor ≤ watermark means a snapshot readable at T always has its feed after T. 1024 per entry bounds the apply time (M8 vacuum lesson). Cost: a consumer away for > 2 min must resync; the feed (2 min of writes) rides along in snapshots and moves. |
| 5 | **Reads are unlogged and leader-only** (`changes` operation, like `snapshot-get`): under `stateMu.RLock`, entries `(after, min(clock, after+limit)]`; 409 if the group doesn't serve the shard; contiguity checked (first entry must be `after+1`, else an internal error, never a silent skip). | Applied entries at or below the clock never change (except trimming, which is refused explicitly). Capping at the clock keeps a replica that replays over a store that's ahead from serving entries it hasn't applied. Follower reads are M9b. |
| 6 | **Bounded long-poll:** `wait` ≤ 1 s (default 1 s). The handler waits on a broadcast channel (closed and replaced whenever a write is applied, a shard is installed or a snapshot restored), never under the lock. | `route` has a 2 s budget, `forwardClient` 5 s, `RemoteStore` 3 s, and `forwarderFor` reads whole bodies: chunked/SSE would need a separate streaming path through the router. Cost: one request per second per idle shard per consumer. |
| 7 | **Resync snapshot:** `GET /changes/{shard}/snapshot?at=T&after=KEY&limit=N` → every live key of the shard at T (default: the current clock), paged by key; 410 `snapshot_too_old` if T < watermark. A consumer resyncs with: page through the snapshot at T, replace its view, stream after T. | M8 MVCC gives a consistent snapshot without stopping writes. Floor ≤ watermark ≤ T means streaming after T can't hit "trimmed". |
| 8 | **Routing by shard:** `changes` and `changes-snapshot` route by `Command.Shard` (`commandShard`), not by key; shard out of range → 400 before the router. Forwarded requests execute locally (hop guard unchanged). | Otherwise the router routes an empty key. |
| 9 | **Snapshot format 9.** An M8 Raft/S3 snapshot is refused (it has a clock but no feed: a silent gap from 0). | `make down && make up`; proven from zero. |
| 10 | **Client + consumer:** `RemoteStore.Changes`, `RemoteStore.ChangesSnapshot`, and `Follow(ctx, store, shard, position, handler)`: resyncs when it has no position or gets 410 trimmed, applies events, checks `ts == position+1` (else error). Exactly-once from the consumer's view: it keeps its position and only applies `ts > position`. | DDIA's consumer offsets. |
| 11 | **Wire format: JSON** with keys/values as strings (like `/txn/commit`). | Readable with curl. Cost: non-UTF-8 bytes come out as U+FFFD (ledgered limit; Go client tests use text). |
| 12 | **Metrics:** `yad_cdc_events_sent_total{group}` (counted where the feed is read: the shard owner's leader, once per event sent), `yad_cdc_consumer_lag{group,consumer,shard}` (clock − position after the read, for requests naming `consumer=`; dropped after 60 s unseen), `yad_cdc_feed_trimmed_total{group}` (410s). `changes` requests count in `yad_requests_total` but not in the latency histogram (a 1 s long-poll would swamp the panel). Dashboard: "CDC events sent per second (per group)" and "CDC consumer lag (events)". | |
| 13 | **CLI:** `yad --engine remote --watch <shard|all> [--from N]` prints events as they arrive (resyncs with a snapshot when needed); `yad --engine remote --demo cdc` runs writers and a consumer that keeps a count of orders per status from the stream and checks it against the database. | |
| 14 | **Negative control (test-only):** `dropMovedFeed` installs a shard without its feed entries; a consumer that is behind at the move must detect the gap. | Proves the fault test can see a lost event. |

## Tasks

### Task 1: feed keys and event encoding
**Files:** new `internal/kvraft/feed.go` (`feedKey`, `feedRange`, `parseFeedKey`, `ChangeEvent{Shard int; Ts uint64; Txn bool; Writes []TxnWrite}`, `encodeEvent`, `decodeEvent`), test `feed_test.go`.
- [ ] Tests: key round trip and ordering (ts 1 < 2 < 256; shard 0 range < shard 1 range; feed ranges don't overlap any `shardRange`); event round trip (values, tombstones, empty value, txn flag); a truncated/unknown event is an error. FAIL → implement → PASS. Commit.

### Task 2: the state machine writes and serves the feed
**Files:** `mvcc.go` (`writeVersions(shard, writes, txn)` adds the feed entry), `shards.go`/`txn.go` callers, `feed.go` (`server.changesAfter`, `ErrFeedTrimmed`, contiguity check, broadcast channel), `appliedVersions` → handles feed keys (drop ts > clock), `snapshot.go` format 9, `command.go` (operations `changes`, `changes-snapshot`, `trim-feed`; fields `After`, `Limit`, `Wait`, `FeedFloors`), `Execute` routes them.
- [ ] Tests: `TestEveryWriteAppendsOneEvent` (put, delete, commit → positions 1,2,3, txn event holds all writes); `TestChangesStopAtTheClock` (feed entry above the clock on disk not returned); `TestChangesRefuseAHoleInTheFeed`; `TestChangesLongPollWakesOnWrite` (returns within the wait once a write applies; returns empty after the wait otherwise); `TestSnapshotRefusesFormat8`; `TestSnapshotKeepsTheFeed`; `TestChangesSnapshotAtTimestamp` (paged, at T sees old values after newer writes, 410 below watermark). FAIL → implement → PASS. Commit.

### Task 3: the feed moves with the shard
**Files:** `shards.go` (`shardForTransfer` adds the feed range, `applyDeleteShard` deletes it, `applyInstallShard` notifies; `dropMovedFeed`).
- [ ] Tests: `TestFeedMovesWithTheShard` (bare servers: transfer payload installs the feed; delete-shard removes it); `TestDeleteShardRemovesTheFeed`. Commit.

### Task 4: trimming
**Files:** new `internal/kvraft/feedtrim.go` (leader loop, `applyTrimFeed`), `ServerOptions.ChangeRetention`.
- [ ] Tests: `TestTrimNeverPassesTheWatermark`; `TestTrimIsBoundedPerEntry`; `TestTrimSkipsShardsNotServed`; reading below the floor → `ErrFeedTrimmed`. Commit.

### Task 5: HTTP, routing, Go client, consumer
**Files:** `httpapi.go` (`GET /changes/{shard}`, `GET /changes/{shard}/snapshot`, metrics), `router.go` (`commandShard`), `forward.go` (410 mapping by error), new `feedhttp.go`, new `feedclient.go` (`RemoteStore.Changes`, `ChangesSnapshot`, `Follow`, `FeedHandler`).
- [ ] Tests (`newHTTPCluster`): `TestChangesThroughAFollower`; `TestConsumerRebuildsTheStateFromTheFeed`; `TestConsumerResyncsAfterTrim` (short retention; `Follow` starting at 0 after trimming resyncs and ends equal); `TestCDCMetrics`; bad shard → 400. Commit.

### Task 6: the feed under faults (+ negative control)
**Files:** new `internal/kvraft/cdc_faults_test.go`.
- [ ] `TestChangeFeedUnderFaults`: sharded harness, unreliable transport, 2 groups, `MaxRaftStateBytes` small, short version retention; writers do puts, deletes and `{cdc}` transactions over 4 shards; nemesis + leader killer on the `{cdc}` shard + 2 moves of it; one live consumer per written shard plus a deliberately slow consumer of the `{cdc}` shard; after the writers stop, drain to the clock, then each consumer's map must equal the snapshot at its position and plain GETs; every event was `position+1`. `TestChangeFeedCatchesALostMove` (`dropMovedFeed`, slow consumer behind at the move → gap detected). Commit.

### Task 7: CLI
**Files:** new `cmd/yad/watch.go`, `cmd/yad/cdcdemo.go`, `main.go` flags, tests with an httptest-backed fake or the real kvraft test cluster.
- [ ] FAIL → implement → PASS. Commit.

### Task 8: dashboard + e2e
**Files:** `deploy/helm/yad/dashboards/yad.json`, new `deploy/e2e/cdc_test.go`: `TestE2EChangeFeedSurvivesLeaderKillAndMove` (consumer on a `{cdc-…}` shard through 127.0.0.1:8080, writers, leader pod deleted, shard moved with `/ctrl/move` and moved back; consumer state = snapshot at its position; events contiguous; Prometheus sees `yad_cdc_events_sent_total` grow).
- [ ] Commit.

### Task 9: proof from zero
- [ ] `make down`, `make up` (timed), `go test -tags e2e -count=1 -v -timeout 40m ./deploy/e2e` → all PASS.

### Task 10: docs
- [ ] README section, journal `docs/journal/ch-m9a-cdc.md`, SVG of the derived-view demo, post draft (part 11).
