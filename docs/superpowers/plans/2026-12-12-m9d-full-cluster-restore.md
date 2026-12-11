# M9d: Full-cluster restore from S3 — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [x]`) syntax. Ledger: `.superpowers/sdd/2026-12-12-m9d-full-cluster-restore/progress.md`.

**Goal:** every disk of every data group and of the shard controller is lost; the cluster comes back, consistently, from a backup in S3 (Floci). Writes acknowledged before the backup are all there; writes after it are lost (RPO = age of the backup) and the restore says so.

**Architecture:** a **coordinated backup** takes a consistent cut across groups: a data pod (`POST /admin/backup`) freezes every group through its Raft log, captures each group's frozen state machine and the controller's config history, thaws, checks the cut, and writes `backups/<id>/…` with the manifest last. A **restore** starts a new *incarnation* of the cluster: `yad-server --restore-from-s3 <id>` verifies the backup and writes `restore/current.json`; pods with empty disks claim a one-time fresh start and seed every replica from the same backup object without the M5 "wait for a leader" rule; pods whose disk belongs to another incarnation refuse to start.

**Tech stack:** Go standard library only.

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` (M9: full-cluster restore from S3; DDIA ch 5 "setting up new followers", backups; ch 9 consistent cuts / causality).

## Global constraints

- Standard library only. Descriptive names, no one-letter variables (except `t`), no comment blocks.
- Every earlier guarantee stays (M5 single-node restore, moves, MVCC, feed, follower reads, serializable).
- `go test -race -short -timeout 300s ./...` green; kvraft stays ≈ 186 s: new heavy tests live in `internal/backup` (unit) and `cmd/yad-server` (process test, `!testing.Short()`).
- Floci keeps its data across the e2e wipe (PVC-only wipe; never `make down` inside a test).

## Review focus

- The cut is simultaneous: captures start only after every group acknowledged its freeze; a capture re-checks, under the state lock, that its freeze is still held (Task 3).
- A frozen group changes nothing: every state-changing command is refused at apply (including reconfigure, install, delete-shard, confirm, vacuum, trim, holds, protocol), the duplicate table is untouched (Task 3).
- A claimed node never seeds unwaiting twice; a claimed node with an empty disk always waits (Task 5).
- A disk from another incarnation never starts (Task 5).
- Feed cursors and transaction snapshots from a lost timeline get 410 / `snapshot_too_old`, including after restoring the same backup twice (Task 3 `PrepareFullRestore`).

## Decisions

| # | Decision | Why / cost if wrong |
|---|---|---|
| 1 | **Coordinated backup (freeze → capture → thaw), not reconcile-at-restore.** Freeze = replicated `backup-freeze{id}` per group, in parallel; once every group acknowledged, read the controller history, capture each group, thaw. | Freezing every group before any capture is a consistent cut (Chandy–Lamport without channels: a write whose cause is outside the cut is refused until the thaw, which comes after every freeze). Snapshots taken at independent moments can show a shard deleted at the old owner but not yet installed at the new one: lost. Cost: writes pause for freeze + capture (tens of ms; measured) and retry inside the router. |
| 2 | **While frozen, apply refuses every state-changing command** (client writes → `ErrFrozen`, 503, router retries; internal ones are no-ops the leader loops repeat). Reads (`get` through the log) still apply. | Anything else (a migration step, a vacuum) would make the cut depend on when the capture is encoded. |
| 3 | **Freezes are a set of ids with an expiry written from the log.** The freeze entry carries the proposer's wall clock (`ProposedAt`); the leader proposes `backup-thaw{expired, ProposedAt}` after 30 s and apply removes every freeze whose deadline ≤ that `ProposedAt`. | A coordinator that dies must not leave a group frozen; replicas must agree, so no replica reads its own clock at apply (M9a holds rule). A set lets a test (or a second backup) hold a freeze of its own. |
| 4 | **Protocol level 2 gates the freeze** (raft `ProtocolLevel` 1 → 2; ranged commits keep needing 1). A freeze is refused before the log and at apply until the group's replicated level is 2. | An old binary would ignore `backup-freeze` and keep applying writes the others refuse (M9c failure mode). |
| 5 | **No storage Format bump** (stays 9). `groupState.Freezes` is additive; a Format-9 snapshot without it decodes as "not frozen", which is right. | An old binary would drop the field, but the protocol gate keeps old binaries out of any group that can freeze. Captures clear `Freezes`. |
| 6 | **The cut is checked before the manifest is written and again at restore.** Per shard: groups with it `serving`/`confirming`, plus groups with it in `handoff` whose new owner hasn't installed it (`pulling`, or still at an older config) = exactly 1. Every group's config N equals the controller's config N; every group of the controller's newest config is in the backup and no other. | Catches a non-simultaneous cut (old owner already deleted, new owner still pulling = 0 holders) and a backup that missed a group. |
| 7 | **S3 layout:** `backups/<id>/groups/<gid>.snap`, `backups/<id>/controller.snap`, `backups/<id>/manifest.json` (**written last**; a backup without a manifest doesn't exist). Manifest: id, created time, storage format, protocol, freeze duration, per object key + size + SHA-256, per group Raft index/term and config number, controller newest config number. Id `<label>-<UTC time>-<random>`; tests use label `test`/`e2e`. | Manifest-last makes a half-written backup invisible. SHA-256 catches a truncated or swapped object. |
| 8 | **Restore = new incarnation.** `restore/current.json {restore id, backup id, generation}` (generation = previous + 1). Pods use the archive prefix `restores/<rid>/groups/<gid>/` (and `restores/<rid>/controller/`); the disk records its incarnation in `<dir>/incarnation`. | Old snapshots and markers of the lost timeline (possibly newer than the backup) must never seed a node of the new one. Nothing is deleted: the old objects stay for forensics; `make down` wipes the bucket. |
| 9 | **One fresh start per node per restore (claims).** An empty disk with a pending restore whose group is in the manifest writes `restores/<rid>/claims/<group|controller>/node-<id>`, then seeds from the backup object **without waiting** (all replicas of the group seed the identical bytes). A node whose claim already exists starts **waiting** (newest snapshot of the new prefix, or empty), never "brand-new". | A node that took part in the new timeline and lost its disk again has forgotten votes and acks: the M5 trap. A first start has promised nothing in the new timeline. Cost: if all three nodes of a group crash between claim and seed, the group waits; rerun the restore (new generation). |
| 10 | **A disk of another incarnation refuses to start.** A pod with data reads `restore/current.json`; if its disk's incarnation differs it exits with an error naming both. If S3 is unreachable it starts anyway with a warning (its prefix comes from its own disk). | Fail-closed would make S3 a dependency of every restart of a healthy cluster. Cost: a stale disk plus S3 down plus a restore already done could rejoin; the restore script refuses while PVCs exist, so that needs two operator mistakes. |
| 11 | **The clock jumps on restore:** each shard's clock, watermark and feed floor become `generation << 40` (refused if the backup's clock is already ≥ that); resync holds and freezes are cleared. Pure function of (backup bytes, generation). | A feed cursor or a snapshot from the lost timeline (or from an earlier restore of the same backup) would otherwise sit above the clock and silently read a different history. Every consumer resyncs once (410); an open transaction gets `snapshot_too_old`. Assumes < 2^40 writes per shard per timeline. |
| 12 | **Controller:** the backup carries its whole history (gob `{Format, Configs}`), read through `Query(num)` after the freezes (so ≥ every group's config). `shardctrl.Server` installs a snapshot (seeded history) on `SnapshotValid`. Every replica also copies each new config to `<prefix>controller/configs/<num>.json` (continuous, idempotent). No log compaction. | Controller-only restore that keeps newer data-group writes is deferred: it needs proof no group is ahead of the newest uploaded config. Losing every controller disk is recovered by the full restore (with its RPO); the continuous copy is the record of what was lost. |
| 13 | **Refusals, all loud:** missing manifest or object, SHA mismatch, storage format ≠ 9, snapshot protocol > binary's, missing controller object, cut rule broken, a group of the restored config missing from the manifest, a pod with data from another incarnation, and (tool) any group/controller address from the manifest that answers `/status` with applied entries. `scripts/restore.sh` also refuses while a `yad` pod runs or a `data-yad-*` PVC exists. | Partial restores are worse than none. |
| 14 | **Operator surface:** `make backup` (POST `/admin/backup` through 127.0.0.1:8080 with the internal token) and `make restore BACKUP=<id>` (verify, refuse, write `restore/current.json`, scale the StatefulSets back to 3, wait). `yad-server --verify-backup <id>`, `--restore-from-s3 <id>`, `--list-backups`. | Backups are on demand; RPO = time since the last `make backup`. |
| 15 | **Tests:** unit (`internal/backup`: cut rule incl. all mid-move states and the non-simultaneous cut, manifest refusals; kvraft: freeze apply rules, expiry, capture, PrepareFullRestore; shardctrl: history snapshot install); process test (`cmd/yad-server`, not short): controller + 2 groups, keys, bank, feed consumer, a shard held mid-move by an extra freeze on the receiving group, backup, kill everything and delete every data dir, restore, check keys / ownership / bank total / feed 410→resync / linearizable post-restore workload / mid-move completes; negative controls; e2e `backup_restore_test.go` (runs first): write, back up, scale to 0, delete PVCs, `make restore`, verify; then `TestE2EWipedNodeRestoresFromS3` (prefix-aware) proves the claim path. | |

## Tasks

### Task 1: `internal/backup` — layout, manifest, cut rule, verify, restore request, claims
**Files:** new `internal/backup/{layout.go,manifest.go,cut.go,verify.go,current.go,claims.go}` + tests.
- [x] Tests: `TestCutAcceptsEveryMidMoveState` (pulling+handoff, confirming+handoff, confirming+absent, lagging new owner), `TestCutRefusesNonSimultaneousCaptures` (old owner absent, new owner pulling), `TestCutRefusesTwoServers`, `TestCutRefusesConfigMismatch`, `TestCutRefusesMissingGroup`; `TestVerifyRefuses{MissingManifest,MissingObject,ShaMismatch,WrongFormat,MissingController}`; `TestCurrentGenerationIncrements`; `TestClaimOnce`. FAIL → implement → PASS. Commit.

### Task 2: controller history snapshot + continuous copy
**Files:** `internal/shardctrl/{history.go,server.go,client.go}`.
- [x] Tests: `TestHistoryRoundTrip`, `TestSeededControllerServesItsHistory` (memory persister seeded, Query answers), `TestClientHistoryReadsEveryConfig`, `OnConfig` callback per new config. Commit.

### Task 3: kvraft freeze / thaw / capture / restore transform
**Files:** `internal/kvraft/{backup.go,backuphttp.go,protocol.go,shards.go,command.go,forward.go,router.go}`, `internal/raft/protocol.go`.
- [x] Tests: `TestFreezeRefusesWritesAndMigration`, `TestFreezeLeavesDuplicateTableAlone`, `TestFreezeNeedsProtocolTwo`, `TestFreezeExpiresByLogTime`, `TestCaptureNeedsItsFreeze`, `TestCaptureClearsFreezes`, `TestPrepareFullRestoreJumpsClocks` (410 for old cursor, snapshot_too_old for old snapshot, second generation above the first), `TestInspectSnapshot`; router retries a frozen write. Commit.

### Task 4: coordinator
**Files:** `internal/backup/coordinator.go`, `internal/kvraft/backupclient.go` (HTTP group client).
- [x] Tests (fakes): freeze failure thaws everyone and writes nothing; controller groups changed → abort; manifest written last; HTTP group client against a real kvraft handler. Commit.

### Task 5: yad-server: incarnation, restore at start, admin endpoint, restore tool
**Files:** `cmd/yad-server/{restore.go,incarnation.go,backupadmin.go,restoretool.go,archive.go,main.go,controller.go}`.
- [x] Tests: fresh start + claim; second start with claim waits; stale incarnation refused; S3 down with data starts; controller seeded; tool refuses live cluster / bad backup. Commit.

### Task 6: process test (full restore)
**Files:** `cmd/yad-server/full_restore_cluster_test.go`.
- [x] As decision 15; negative controls (manifest missing a group object refused; restore without controller object refused). Commit.

### Task 7: scripts, Makefile, e2e
**Files:** `scripts/{backup.sh,restore.sh}`, `Makefile`, `deploy/e2e/backup_restore_test.go`, `deploy/e2e/restore_test.go` (prefix-aware).
- [x] `make down && make up` from zero; `go test -tags e2e ./deploy/e2e`. Commit.

### Task 8: docs
- [x] README section, journal `docs/journal/ch-m9d-full-restore.md`, post draft part 14. Commit + push, CI green.
