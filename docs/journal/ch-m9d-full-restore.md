# M9d — Every disk gone: consistent backups and a full-cluster restore

*Milestone: M9d · Date: 2026-12-12 · DDIA ch 5 ("setting up new followers", backups), ch 9 (consistent snapshots across partitions, "the causal order is not a total order") · Chandy and Lamport, "Distributed snapshots"*

## The result

- **`make backup` takes one consistent picture of the whole cluster** (every data group plus the shard controller's whole config history) and writes it to S3 (Floci). Writes pause while it happens: **35–235 ms** in the process test, 58 ms on kind.
- **`make restore BACKUP=<id>` brings back a cluster whose every disk is gone.** M5 could rebuild one lost disk from S3; with every disk lost, every node restored and then waited forever for a leader that never came. Now every node seeds from the same backup and may vote at once.
- **What is lost is said out loud.** Everything acknowledged before the backup is back; everything after it is gone (the RPO is the time since the last backup). Change-feed consumers get `410` once and resync; open transactions get `snapshot_too_old`.
- **It refuses loudly** when a backup object is missing or its SHA-256 differs, when the backup has no controller history, when the storage format or protocol is newer than this build, when the groups disagree about who owns a shard, when any node of the backed-up cluster still answers, and when a disk from before the restore tries to start.

![Why the copies must be taken together, and what a restore keeps and loses](../images/full-restore.svg)

The process test (`TestFullClusterRestoreFromS3`, 9 processes, a fake S3) on one run:

```text
backup test-20261211T211209Z-b5f46f66: writes paused 35 ms; group 1 at config 3, group 2 at config 2; controller at config 3
every disk lost: without a restore, every node waits for a leader that never comes (the M5 rule)
refused: a manifest pointing at a missing group object; a backup without the controller's configs
restored: leaders elected and the half-done move finished 640ms after the pods started
200 of 200 writes from before the backup are there; 30 of 30 writes after it are gone (RPO); the 10 keys of the shard caught mid-move are on group 2
feed consumer at 39 (lost timeline) got 410; resync snapshot at 1099511627776 has the 15 events from before the backup
bank after the restore: 70 commits, aborts map[write_conflict:22], final total 600
post-restore workload: 755 operations, linearizable
a disk from before the restore refuses to start
a node wiped again after the restore waited for the leader and caught up (its fresh start was already claimed)
```

Look at the first line: group 1 is at config 3 and group 2 at config 2. The backup caught a shard **in the middle of a move**: group 1 had handed it off, group 2 had not installed it yet. That is still a consistent cut (the next section says why), and after the restore the move simply finishes.

On the kind cluster (before the fix pass; a second `make up` for the fix-pass code was stopped by the host running low on memory, so the fix pass is proven by the process test and CI only), from `make down` (20 s) + `make up` (3 min 38 s, two groups + controller), the e2e suite ran until the host ran low on memory and the run was stopped during the 8th test (`TestE2EReadLatencyByPath`). The 7 tests that finished all passed; the rest (the M5 wiped-node restore, add-group, the bank, the phantom demo and the latency test) did not run this time:

| Test | Result |
|---|---|
| `TestE2EFullClusterRestoreFromBackup` (82 s) | backup of 2 groups, 90 024 bytes, controller at config 2, writes paused 58 ms; every pod stopped and all 9 PVCs deleted, Floci kept; `make restore` took 31 s; disaster to every group serving again 35 s (generation 1); 300 of 300 keys from before the backup back, 50 of 50 after it gone; feed consumer at 54 got 410, resync snapshot at 2^40 with the 20 early events; bank 209 commits, total 800; 1901 operations afterwards, linearizable |
| Run after the restore, in the restored cluster | change feed under a leader kill and a move, chaos (linearizable), leader pod deleted, restart all, reads under chaos: all passed |

---

## Why one disk was easy and every disk is hard

Like I'm five: three friends each keep a copy of the class diary. If one of them loses theirs, they copy a friend's. M5 did that: a node with an empty disk downloads its group's newest snapshot and catches up from the leader. If **all** of them lose their diaries, there is nobody to copy from. Worse, YAD has many diaries: one per group of shards, plus the controller's diary of who owns which shard. Photos of each diary taken at different times don't fit together.

Two problems, then:

1. **The pictures must fit together.** Each group's last S3 snapshot was taken whenever that group felt like it. Group 1's might be from before a shard moved to group 2, and group 2's from after it moved: the shard is then in both (a duplicate) or in neither (lost). DDIA ch 9 calls the fix a **consistent snapshot** (a consistent cut): a set of per-node states such that if a state includes receiving something, it also includes sending it.
2. **The restored cluster must be allowed to start.** M5's rule "an empty disk waits for a leader that already exists" is right for one wiped node (it might otherwise vote with stale data and elect a leader that lost writes) and fatal when every node is wiped: nobody votes, nobody leads.

## A consistent cut: freeze everyone, then photograph

The simplest consistent cut is to stop the world: make every group stop changing, then copy each one, then let them go. Shards move between groups only through the groups' own logs (M7), so if no group applies anything, no shard can be half-sent while I copy.

"Stop changing" has to go through Raft, otherwise the leader stops and a follower that becomes leader a moment later doesn't know. So a freeze is a log entry:

```go
func refusedWhileFrozen(operation string) bool {
	switch operation {
	case OperationGet, OperationBackupFreeze, OperationBackupThaw:
		return false                        // reads, and the freeze/thaw entries themselves
	}
	return true                             // put, delete, commit, shard moves, config changes...
}
```

At the top of `applyCommand`, a group with a freeze in force answers every other command with `ErrFrozen`, and changes nothing, not even the duplicate table (so the client's retry later is applied normally, exactly once). Over HTTP that is a 503 with the header `X-YAD-Frozen`, and the router retries within its usual 2 s budget. That is why the client sees a pause, not an error.

The coordinator (`internal/backup/coordinator.go`) does:

1. Ask the controller for its newest config: these are the groups.
2. Freeze **every** group, in parallel, with the same backup id. Wait for all of them.
3. Only now read the controller's history and copy each group's state machine (`GET /internal/backup/capture?id=`, answered only while that freeze is in force).
4. Thaw every group, always, even when something failed.
5. Check the cut (below), then write the objects and, **last**, the manifest.

Step 2 before step 3 is the whole trick. If I copied group 1 while group 2 was still running, group 2 could finish receiving a shard that group 1's copy still owned.

**What if the coordinator dies while every group is frozen?** The cluster would refuse writes forever. So a freeze has a deadline (30 s), and the deadline is decided **in the log**, not by each replica's clock: the leader proposes a thaw with no id and its current time, and every replica removes the freezes whose deadline has passed *at that logged time*. Replicas with skewed clocks still agree.

**A rolling upgrade.** An old replica would not understand a freeze entry and would apply the writes the others refuse. So freezes use M9c's protocol level: level 2 means "every replica of this group understands backup freezes", and a freeze before that is refused (`ErrBackupNotEnabled`, 412).

## Checking the cut

Each captured group says, for each of the 12 shards, what it thinks: serving, pulling (on its way in), handoff (sent away, waiting for the new owner to confirm), confirming, or absent. The rule:

```go
case cut.serves(shard):                                     // serving or confirming: it holds the data
	holders = append(holders, gid)
case cut.Status[shard] == StatusHandoff && !installedAtNewOwner(byGroup, cut, shard):
	holders = append(holders, gid)                          // sent, but the receiver's copy doesn't have it yet
```

Every shard must have **exactly one** holder. A shard in handoff counts for the old owner until the new owner's snapshot shows it installed: then the old owner's copy is just leftovers waiting to be cleaned up. Plus two more checks: each group's config must be the controller's config of the same number (shard for shard), and the groups captured must be exactly the groups in the controller's newest config.

So the shard caught mid-move in the test is held once, by group 1 (handoff, not yet installed at group 2). After the restore, group 2 pulls it from group 1 as in M7, and that move takes 640 ms.

## What's in the bucket

```text
backups/<id>/groups/1.snap          the group's state machine (gob), as one Raft snapshot
backups/<id>/groups/2.snap
backups/<id>/controller.snap        every controller config, 0..newest
backups/<id>/manifest.json          written last: id, time, storage format, freeze ms, size and SHA-256 of each object
restore/current.json                {restore, backup, generation}: which incarnation the cluster is in
restores/<restore id>/...           that incarnation's snapshots, markers and fresh-start claims
```

A backup without a manifest doesn't exist (`--list-backups` doesn't show it): if the coordinator dies halfway, nothing half-written can be restored. Every object is checked against its size and SHA-256 before it is used.

## A restore is a new incarnation

`make restore BACKUP=<id>` (`scripts/restore.sh`) runs `yad-server --verify-backup`, then refuses while any YAD pod or disk exists, then `yad-server --restore-from-s3 <id>`, which:

1. downloads and checks everything again (SHA-256, format, protocol, the cut),
2. asks each server address of the backup's newest config, and the controller, for `/status` with a 1 s timeout, and refuses if anything answers ("still answer"),
3. takes the next generation with a conditional write and then writes `restore/current.json` (fix pass, below).

Then the StatefulSets scale back to 3, and each pod decides at startup (`prepareStart` in `cmd/yad-server/startup.go`):

| The pod's disk | What it does |
|---|---|
| has data from this incarnation | starts normally |
| has data from another incarnation | **refuses to start**: "this disk belongs to incarnation X, but the cluster was restored from backup B as incarnation Y" |
| has data, and S3 can't be reached | **exits** and Kubernetes retries: it can't tell whether the disk is from before a restore (fix pass; see below) |
| empty, and its group is in the backup, first time | **claims its fresh start**, seeds from the backup and may vote at once |
| empty, and its fresh start was already claimed | waits for the leader, like M5 |
| empty, its group isn't in the backup | starts as a new member, like M5 |

The claim is the subtle one. "Seed from the backup and vote at once" is safe only once per node: every replica starts from the same bytes at the same Raft index, so any of them may lead. But if a node had already joined the restored cluster, then lost its disk again, seeding it from the backup would make it a voter with *older* data than the others have committed, which could elect a leader that loses acknowledged writes. So the first start writes an object `restores/<rid>/claims/group-1/node-0`; any later start of node 0 finds it and waits. The test wipes a node after the restore to prove it.

```go
fresh, err := backup.Claim(ctx, store, current, nodeMember.name, nodeMember.nodeID)
...
if !fresh {                                       // this node already had its one fresh start
	started.restoredIndex, err = prepareDisk(ctx, persister, started.archive, nodeMember.checkSnapshot, true)
	return started, err                           // true: wait for a leader, as in M5
}
...
raft.SeedForFullRestore(persister, index, term, seed)   // like M5's seed, but without the "don't vote yet" flag
```

The object is read and checked **before** claiming, so a broken object never uses up a node's claim.

## The clock jump: old cursors must not come back to life

The restored state is older than what clients saw. A change-feed consumer may be at position 120 when the backup had the shard at 100. After the restore the shard would count 101, 102, ... again, and the consumer would ask for "after 120" and get events that **are not** the events it saw at 101–120. Silent garbage.

So the restore moves every shard's clock forward to `generation << 40` (2^40 for the first restore, 2^41 for the second):

```go
base := uint64(generation) << restoreClockShift                 // 1 099 511 627 776 for generation 1
txnState.Clock, txnState.Watermark, txnState.FeedFloor = base, base, base
txnState.Holds = nil                                            // nobody's open snapshot survives
```

`FeedFloor = base` means "the feed starts here": any cursor below it gets `410 Gone` and resyncs from a snapshot (M9a), exactly like a consumer that fell behind a trim. `Watermark = base` means any open transaction (its snapshot is below) gets `snapshot_too_old`. Positions of the lost timeline (below 2^40) never become valid again. Two restores of the same backup get different generations, so even cursors from the first restored timeline are refused by the second.

## Tests

| Test | What it proves |
|---|---|
| `TestCut*` (backup) | a shard in two groups, in none, a handoff installed or not at the new owner, a group's config that differs from the controller's, a missing group, a group not in the controller's newest config |
| `TestWriteThenLoad`, `TestLoadRefuses*` (backup) | manifest last; empty controller and no groups refused; missing object, wrong size, wrong SHA-256, newer storage format: each refused with its own message |
| `TestCoordinator*` (backup) | freeze all before any capture; a failed freeze still thaws everyone; groups changing during the freeze aborts; a cut that doesn't check out writes nothing |
| `TestStartRestoreIncrementsTheGeneration`, `TestClaimOnce` (backup) | generation = previous + 1; the second claim of a node is not fresh |
| `TestHistoryRoundTrip`, `TestSeededControllerServesItsHistoryAndGoesOn`, `TestEveryReplicaReportsEachNewConfig` (shardctrl) | encode/decode; a controller seeded with a history serves it; each new config reaches the `OnConfig` hook on every replica |
| `TestSeedForFullRestoreVotesAtOnce` (raft) | a seeded node grants a vote immediately; M5's seed still doesn't |
| `TestFreeze*`, `TestCaptureNeedsItsFreezeAndClearsFreezes`, `TestInspectRefusesANewerProtocol`, `TestPrepareFullRestoreMovesEveryOldPositionBelowTheFloor`, `TestBackupGroupClientFreezesCapturesAndThaws` (kvraft) | writes refused while frozen and the duplicate table untouched; freeze refused below protocol 2; expiry by logged time; capture only under its own freeze; clock jump, 410, `snapshot_too_old`; a frozen put through HTTP finishes ~410 ms later; a wrong token is refused |
| `TestFirstStartOfARestoreSeedsWithoutWaitingSecondStartWaits`, `TestDiskOfAnotherIncarnationRefusesToStart`, `TestUnreachableBucket`, `TestSeedRefusesAChangedObject`, `TestGroupMissingFromTheBackupStartsNew`, `TestControllerSeedsTheBackedUpHistory`, `TestStartWithoutARestoreUsesTheOriginalPrefix` (yad-server) | every row of the startup table above, including a bad SHA-256 and an unreachable bucket |
| `TestFullClusterRestoreFromS3` (yad-server, not `-short`; CI job `heavy`) | the run at the top: 9 processes, keys, a bank, a change feed, a shard mid-move, backup, a live restore refused, every disk deleted, the stall shown, two broken manifests refused, restore, then keys, ownership, bank, feed, linearizability, a stale disk, a second wipe, and then a second backup and restore. 25 s |
| `TestE2EFullClusterRestoreFromBackup` (kind) | the same on Kubernetes through `make restore`, with the bucket on Floci; first `make restore` against the live cluster must refuse and leave the marker alone (checked by hand on this run: refused, exit 2, listing the 9 pods and PVCs) |

`go test -race -short ./...`: kvraft 120 s and raft 112 s locally after the fix pass (the five fault runs moved to the `heavy` job). CI numbers are in the fix-pass section.

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| First plan: restore each group from its newest M5 snapshot | Those snapshots are taken at unrelated moments; a shard in the middle of a move can end up in two groups or none | A coordinated freeze, then the copies; the cut check refuses anything else |
| First plan: let every empty disk seed and vote whenever a restore marker exists | A node that lost its disk *after* the restore would come back with older data and still vote | One fresh start per node, recorded as a claim in S3 |
| First plan: start the restored clocks where the backup left them | A feed cursor from after the backup would point at different events in the new timeline | Jump every clock to `generation << 40` |
| A freeze that only the leader knew about | A new leader would accept writes in the middle of the backup | The freeze is a log entry; expiry is decided at a logged time |
| The seeded raft node wouldn't vote in its test | A freshly started node refuses votes until it has heard from no leader for a timeout | The test clears the "last contact" time; the real path waits that timeout once |
| The seeded controller answered "no replica answered" | ReadIndex refuses until the new leader commits its first entry | Retry, as every real caller already does |
| `TestPrepareFullRestore…` counted 1 commit instead of 2 | Its second commit used an old snapshot and lost to a write conflict | Begin a new transaction for it |
| Comparing gob bytes to show `PrepareFullRestore` doesn't touch data | Gob writes maps in random order | Compare decoded states |
| `restore_test.go` (M5) looked for snapshots under `groups/` | After a restore they live under `restores/<rid>/groups/` | It reads `restore/current.json` first; the new e2e file sorts first, so the M5 test runs in a restored cluster (this run was stopped before it got there) |
| (review) Reading the backup object after claiming | A bad object would use up the node's claim and leave it waiting forever | Read and check first, then claim |

## The fix pass: what a fresh review found

A reviewer who hadn't seen the design read the code cold. The freeze, the cut rule, the expiry in the log, the manifest checks and the clock jump held up. Five things didn't:

| Finding | Why it was wrong | Fix | Test (red, then green) |
|---|---|---|---|
| **A backup taken after a restore could never be restored** (critical) | `--verify-backup` dry-ran `PrepareFullRestore(data, 1)`, and after the first restore every clock is already above 2^40, generation 1's start | The next generation is the largest of: current + 1, every generation ever taken + 1, and (highest clock in the backup >> 40) + 1. That also covers a bucket that lost `restore/current.json` | `TestFullClusterRestoreFromS3` now restores twice: write 50 keys after the first restore, back up, delete every disk, restore again. On the old code: "shard 0's clock 1099511627842 already reached generation 1's start". Now: generation 2, 250 keys back, clocks at 2^41 |
| **A stale disk could fork the restored cluster** while S3 was down | Ruling 10 let a disk with data start when the bucket couldn't be read. Its Raft term is usually *higher* than the backup's, so it could win an election and overwrite the restored log; Raft knows nothing about incarnations | Fail closed: no bucket, no start. And a fence: seeded nodes start at term `generation << 20 + backup term`, so an old disk's log is never "up to date enough" to get their vote | `TestUnreachableBucket` (now must refuse), `TestRestoredNodesRefuseAVoteFromAStaleDisk` (candidate at term 500, log term 400: the seeded node voted for it before the fence) |
| **Two restores at once** could both write generation N with different restore ids, and pods of one group could seed from different backups | Read `restore/current.json`, add 1, write it: a read-then-write race | `restore/generations/<N>.json` is written with `If-None-Match: *`; the loser gets "another restore took generation N first" and changes nothing. `restore/current.json` must match its generation's file. Claims use the same conditional write. I checked Floci by hand: the second conditional put is refused | `TestConcurrentRestoresExactlyOneWins` (both restores read before either writes: 0 of 2 failed before, exactly 1 now), `TestCurrentMustMatchItsGeneration`, `TestPutIfAbsentRefusesAnExistingKey` |
| **The liveness probe passed when it could reach nothing** | Any error counted as "not running", including "no such host" | Only "connection refused" means stopped; no such host or no answer means "can't tell", and the tool refuses unless `--force` | `TestProbeTellsStoppedFromUnreachable` (on Windows "refused" is error 10061, not `ECONNREFUSED`: the first run counted it as unknown), `TestRestoreRefusesWhenItCannotSeeTheCluster` |
| **The full-restore test never ran in CI**, and kvraft's `-race` run was close to the 300 s budget with fault tests that failed on slow runners | The process test is skipped under `-short`; the fault tests waited 10 s for groups to settle while one migration step takes up to 4 s | A second CI job, `heavy`, runs the full-restore test and the five fault runs without `-race` and without `-short`; under `-short` they are skipped. Settle deadlines are ×3 under `-race` or on CI | CI run 48887519241: `test`, `heavy` and `infra` green. kvraft under `-race -short` 123.7 s on CI (185–241 s before); `heavy`: full restore 23 s, the five fault runs 115 s |

CI then caught one more of my own: `TestBackupGroupClientFreezesCapturesAndThaws` asked one replica for a capture right after the thaw and expected a refusal, but a follower that hasn't applied the thaw yet still holds the frozen cut and rightly answers. The test now waits until every replica refuses.

The `-race` run also turned up a data race older than M9d: `NewServer` started its background goroutines (M9c's protocol gate reads `server.state`) before it had set `server.state`. One run in 20 of `TestRangedTransactionSpansAShardMove` failed on it; with the goroutines started after the setup, 20 of 20 pass.

---

## Limits (on purpose), and what's next

- **RPO = time since the last backup.** There is no continuous log shipping; scheduling `make backup` is up to you.
- **Writes pause** for the whole backup (tens to a few hundred ms here; it grows with the data, since every group is copied while frozen). Clients see a delay rather than an error only while the pause stays under the router's 2 s retry budget; past that, writes fail with 503 and the client retries. A copy-on-write capture would shorten the pause.
- **One object per group.** The state is held in memory and copied as one gob; fine for this size, not for gigabytes.
- **Restoring only the controller** while keeping the groups' newer data is not supported (every controller config is copied to S3 as it is made, so the data is there for it).
- **A crash between claiming and seeding** leaves that node waiting; with all three of a group in that window, the group stalls again. The window is one local write.
- **`--restore-from-s3` checks that nothing answers**, not that every disk is gone. From outside the cluster network (the host, for kind) it can't resolve the pods, so it refuses unless `--force`; `scripts/restore.sh` checks for YAD pods and PVCs itself and then passes `--force`. The e2e test runs `make restore` against the live cluster first to prove it refuses.
- **An S3 outage keeps restarting pods down** until the bucket answers (the price of refusing stale disks).
- **Freeze expiry trusts the leader's clock** (a skewed leader thaws early or late, still the same on every replica); read-only log commands are refused while frozen; reading the controller history is one call per config inside the freeze; `--list-backups` sorts by label, not time.
- **The internal token guards `/admin/backup`.** Anyone with it can pause writes for up to 30 s.
- **Next:** this is the last milestone of the plan.

---

## Glossary

| Word | Meaning |
|---|---|
| Consistent cut | A set of per-node states where every received message was also sent; for YAD, every shard held by exactly one group |
| Freeze / thaw | Log entries that make a group refuse every state change, then allow them again |
| Manifest | The backup's table of contents, written last; no manifest, no backup |
| RPO | Recovery point objective: how much acknowledged data a restore may lose |
| Incarnation | One life of the cluster after a restore; disks remember theirs |
| Generation | How many restores the bucket has seen; sets the clock jump |
| Claim | An S3 object saying a node already had its one fresh start in this incarnation |
