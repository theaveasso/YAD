# M9c: Serializable transactions with range reads — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [x]`) syntax. Ledger: `.superpowers/sdd/2026-12-12-m9c-serializable/progress.md`.

**Goal:** transactions can scan a key range at their snapshot, and the `serializable` level catches phantoms: a commit aborts if any transaction committed after its snapshot wrote a key it read or a key inside a range it scanned.

**Architecture:** exact backward validation (optimistic concurrency control) in the replicated apply loop. Point reads keep M8's one-seek check; each read range is checked against the shard's change feed (M9a) entries in (snapshot, applied clock], which are always present because the feed floor never passes the watermark and a snapshot below the watermark is refused. No new replicated state. A scan is an unlogged snapshot read like M8's snapshot get (follower-capable as in M9b). `--min-isolation serializable` refuses snapshot-isolation commits so that the whole history is serializable.

**Tech stack:** Go 1.27 standard library.

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` (M9: "true serializability"; DDIA ch 7 "Serializable Snapshot Isolation", "phantoms", "predicate locks / index-range locks").

## Global constraints

- Standard library only. Descriptive names, no one-letter variables (except `t`), no comment blocks.
- Every earlier guarantee stays: linearizable plain ops, shard moves, S3 restore, the bank invariant under SI, the gap-free change feed, every read path.
- `go test -race -short -timeout 300s ./...` stays green (kvraft ≈ 123 s): one new fault run, no op-count or commit floors.
- Transactions stay single-shard. Keys and values in commit bodies are text; range bounds are bytes (base64 in JSON).

## Review focus

- A range must not reach outside its shard: both bounds inside one complete `{tag}` (Task 1 `TestRangeMustStayInsideOneTag`).
- The validator fails closed: a missing feed entry between snapshot and clock is an error, never "no conflict"; the scan stops at the applied clock, not the end of the stored feed (Task 2 `TestRangeValidationFailsClosedOnAFeedHole`, `TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes` with a ranged commit).
- A ranged transaction survives a shard move: scan at the old owner, insert lands, move, commit at the new owner → `read_range_conflict` (Task 3).
- A truncated scan (limit reached) protects only what it returned: covered range `[start, lastKey+0x00)` (Task 4 `TestTruncatedScanCoversOnlyWhatItReturned`).
- Read-your-own-writes inside a scan: buffered puts appear, buffered deletes vanish (Task 4).

## Decisions

| # | Decision | Why / cost if wrong |
|---|---|---|
| 1 | **Exact backward validation, not SSI.** At commit: written keys unchanged since the snapshot (SI), read keys unchanged (M8), and no write after the snapshot inside any read range. | The server keeps no open-transaction state (M8 ruling); SSI needs the read sets of concurrent transactions (SIREAD locks) to find rw-antidependency pivots, i.e. new replicated per-shard state that would have to move with shards and be vacuumed. Validation runs at one point in the log with everything before it known, so "nothing I read changed" makes every committed transaction equivalent to running alone at its commit position: commit order is the serial order. Cost: aborts some transactions SSI would let through (a T whose read was overwritten but with no second rw edge). Only one mode exists, so abort rates are compared SI vs serializable, not SSI vs OCC. |
| 2 | **Ranges are checked against the change feed** (entries in (snapshot, clock], each event's keys tested against each range), not by scanning versions. | Cost is proportional to concurrent commits, not to range size × retained versions (a `{bank}` audit range holds 30 s of versions). Feed floor ≤ watermark ≤ snapshot, so the entries exist; a count mismatch is an error (fail closed). At most 4096 entries per check, else abort `validation_too_long`, so one log entry's apply work stays bounded (M8 vacuum lesson). |
| 3 | **Range shape:** `[Start, End)` in user-key bytes; `Start` begins with a complete non-empty `{tag}`, and `Start < End ≤ prefixEnd("{tag}")`. Prefix scans are `[p, prefixEnd(p))`. | Every key in such a range has the tag, so the whole range is in `ShardOf(Start)`; `checkSingleShard` and the scan handler check it. A free `[a,b)` would span 12 shards and the shard-local answer would silently miss keys. |
| 4 | **Scan API:** `GET /txn/scan?shard=&snapshot=&start=&end=&limit=` (bytes URL-escaped; limit ≤ 1000) → `SnapshotPage` (M9a type). An unlogged snapshot read: leader by default, any replica with `read=follower`, 503 when ahead, 410 when too old. Shares the visible-range loop with `changes-snapshot`. | One code path for "keys visible at S". |
| 5 | **Client records the covered range**: whole range when not truncated, `[start, lastKey+0x00)` when `More`. Buffered writes overlaid; if overlay exceeds the limit, trim and shrink the covered end. (Changed during the build: limit 0 reads every page; a limit is filled past own deletes, so fewer keys than the limit means the range is complete; paging stops when the next start reaches the end.) Commit body: `"ranges":[{"start":b64,"end":b64}]`, sent only when serializable. | A truncated scan says nothing about keys past its last one. |
| 6 | **New abort reasons** `read_range_conflict`, `validation_too_long`; check order write → read → range. Test-only `skipRangeValidation` (M8 point-only behaviour) is the negative control. | |
| 7 | **Mixed isolation: `--min-isolation` server flag** (`snapshot` default, `serializable` refuses an SI commit with 400 in `Server.Execute`, before the log). Plain PUT/DELETE stay allowed (a blind one-key write has no reads, it is serializable at its log position). Chart value `minIsolation`. The guarantee "every committed history is serializable" needs `serializable`; with `snapshot`, each serializable transaction is still atomic at its commit point, but SI writers can produce anomalies (M8 caveat stays, narrowed). | Checked before proposing, so replicas never disagree; a node with a different flag during a roll could let one SI commit through (cost: that commit may be anomalous). Default stays `snapshot` so the SI demos and the SI bank e2e keep working. |
| 8 | **Read-only transactions still commit locally (M8 ruling 12 stands).** | With every writer validated, the state at snapshot S is exactly the serial (commit-order) state after commit S, so a reader of one snapshot is placed at S. Fekete's read-only anomaly needs a writer that committed with a stale read, which validation refuses (`TestReadOnlyAnomaly`: happens under SI, not under serializable). |
| 9 | **No storage Format bump** (stays 9): no new persisted state; ranges ride in the Raft command (gob, additive field). | Cost: an old binary applying a ranged commit ignores the ranges → a mixed-version group during a rolling upgrade could diverge on such a commit. Ranged commits only come from new clients; proven from zero. |
| 10 | **GC:** nothing new: a snapshot below the watermark is refused (`snapshot_too_old`) before any range check; above it, feed entries are guaranteed. | Test both after trim + vacuum. |
| 11 | **Metrics:** `yad_txn_aborts_total{reason="read_range_conflict"}` (existing family), new `yad_txn_range_checks_total` and `yad_txn_range_events_scanned_total`; scans counted in `yad_reads_total{operation="txn-scan"}` and the request histogram. Dashboard panel "Serializable range checks". | |
| 12 | **Serializability checker** (`internal/serialcheck`): Adya direct serialization graph from a history with unique written values: ww by commit ts, wr from observed values, rw item and predicate anti-dependencies (a key absent from a scan read the "initial" version; edge to the first later writer). Cycle = not serializable. Driven deterministically in-process (seeded interleaving on one server). | Doesn't trust the commit order; negative controls SI and `skipRangeValidation` must produce a cycle. |

## Tasks

### Task 1: KeyRange, range validation at commit
**Files:** new `internal/kvraft/ranges.go` (`KeyRange{Start, End []byte}` JSON `start`/`end`, `PrefixRange(prefix []byte) KeyRange`, `prefixEnd`, `(KeyRange) valid() bool`, `(KeyRange) contains(key) bool`, `(server) rangeConflict(shard int, snapshot uint64, ranges []KeyRange) (string, error)`), `txn.go` (`Command.ReadRanges`, `checkSingleShard`, `commitConflict`, abort consts), `command.go`, tests `ranges_test.go`.
- [x] Tests: `TestRangeMustStayInsideOneTag` (no tag, empty tag, end past tag, end ≤ start → `ErrBadCommit`); `TestInsertIntoAReadRangeAborts` (`read_range_conflict`); `TestDeleteInsideAReadRangeAborts`; `TestWritesOutsideTheRangeCommit`; `TestSnapshotIsolationIgnoresRanges`; `TestSkipRangeValidationLetsThePhantomIn`; `TestRangeValidationFailsClosedOnAFeedHole`; `TestValidationTooLong`. FAIL → implement → PASS. Commit.

### Task 2: replay, moves, GC
**Files:** `replay_test.go`, `txn_move_test.go`/`sharded_test.go`, `vacuum_test.go`.
- [x] Extend `TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes` with ranged commits; `TestRangedTransactionSpansAShardMove`; `TestRangedCommitAfterTrimAndVacuum` (below watermark → `snapshot_too_old`; above → still `read_range_conflict`). Commit.

### Task 3: snapshot scan (server, HTTP, routing)
**Files:** `feedread.go` (extract `visibleRange(shard, at, start, end []byte, limit) (SnapshotPage, error)`), `txn.go` (`snapshotScan`), `command.go` (`OperationTxnScan = "txn-scan"`, `Command.End`), `txnhttp.go`, `httpapi.go` (`GET /txn/scan`), `server.go`, `feedhttp.go` (`commandShard`), `router.go` (`isFollowerRead`), `reads.go`.
- [x] Tests: `TestSnapshotScanSeesTheSnapshot` (later inserts/deletes invisible, tombstones skipped, limit + More); `TestScanThroughAFollower` (HTTP, `read=follower`); bad range → 400. Commit.

### Task 4: Go client, CLI, min-isolation
**Files:** `txnclient.go` (`(*RemoteTxn) Scan(keyRange KeyRange, limit int) ([]kv.KV, error)`, `ScanPrefix(prefix []byte, limit int)`), `server.go` (`ServerOptions.MinIsolation`, `ErrIsolationTooWeak`), `httpapi.go`, `cmd/yad/txn.go` (`scan <prefix> [limit]`), `cmd/yad-server/main.go` (`--min-isolation`), chart.
- [x] Tests: `TestTruncatedScanCoversOnlyWhatItReturned`; `TestScanSeesItsOwnWrites`; `TestMinIsolationRefusesSnapshotCommits` (plain put still fine); shell `scan`. Commit.

### Task 5: phantom and read-only-anomaly demos
**Files:** new `internal/txnworkload/phantom.go` (`RunPhantom(begin BeginWith, tag string, serializable bool) (PhantomResult, error)`), `txnworkload.Txn` gains `ScanPrefix`, `cmd/yad/phantom.go` (`--demo phantom`), tests `phantom_test.go` (kvraft, HTTP), `readonly_anomaly_test.go`.
- [x] `TestPhantomDependsOnIsolation`: SI → 2 bookings; serializable with `skipRangeValidation` → 2; serializable → 1, second `read_range_conflict`. `TestReadOnlyAnomaly` (Fekete batch/receipts): SI → report sees batch 1 closed and later a receipt appears in it; serializable → receipt txn aborts. Commit.

### Task 6: serializability checker + randomized histories
**Files:** new `internal/serialcheck/check.go`, `check_test.go`; `internal/kvraft/history_test.go`.
- [x] Checker unit tests on hand-built histories (write skew cycle, phantom cycle, read-only anomaly cycle, an acyclic one, an aborted txn ignored). `TestRandomHistoriesAreSerializable` (fixed seeds, serializable, 0 cycles); `TestCheckerFindsCyclesWithoutValidation` (SI and `skipRangeValidation`: a cycle found within the fixed seeds). Abort counts logged per mode. Commit.

### Task 7: bank + bookings under faults, serializable
**Files:** `internal/txnworkload/bank.go` (`Bookers`, scanning auditors check each slot ≤ 1 booking), `bank_test.go`.
- [x] `TestSerializableBankAndBookingsUnderFaults` (unreliable transport, nemesis, leader kills, two moves; serializable; no floors). Commit.

### Task 8: metrics, dashboard, e2e
- [x] Metrics test; dashboard panel; `TestE2EPhantomDependsOnIsolation`; `go vet -tags e2e ./deploy/e2e`. Commit.

### Task 9: proof from zero
- [x] `make down`, `make up`, full e2e suite.

### Task 10: docs
- [x] README section, journal `docs/journal/ch-m9c-serializable.md`, SVG, post draft (part 13).
