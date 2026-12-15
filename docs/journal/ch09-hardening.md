# Ch 9 (again) — Making Raft Survive the Real World

*Milestone: M3 · Date: 2026-12-10*

## The result

- **A YAD node can crash at any moment and come back without forgetting anything.** Raft's term, vote and log are saved to disk before the node answers anyone.
  - `TestClusterRestartAll`: 3 real processes, 100 writes, **kill all 3**, start them again on the same folders → all 100 readable, new writes accepted.
  - `TestClusterRestartFollower`: kill a follower, write 100 more without it, restart it, then restart the other two → nothing missing.
- **The log no longer grows forever.** Each server snapshots its database when the Raft state passes a size limit and throws away the log pages the snapshot already covers. A follower that is too far behind gets the snapshot instead of the pages.
- **A retried write is applied once.** Each client numbers its requests; a server that has already applied request #7 from client X ignores a second #7.
- **A linearizability checker proves the whole system behaves like one copy of the data**, under a network that drops, delays and reorders messages while a "nemesis" splits the cluster and crashes nodes.
  - `TestLinearizableUnderFaults`: 5 servers, 5 clients, 10 s of chaos. **5 runs out of 5: ok**, between 230 and 891 operations per run, 11–19 nemesis events each.
  - `TestCheckerCatchesBrokenServer`: the same test with reads served from each server's local copy. **Caught as illegal on the first attempt, 5 runs out of 5.**
- Everything passes with Go's race detector.

| What I did to the cluster | What happened |
|---|---|
| Kill all 3 processes after 100 writes | Restarted from disk, all 100 readable |
| Kill a follower, write 100 without it | It came back and caught up |
| 10 s of partitions + crashes + 10% message loss | Every history linearizable |
| Turn on "read from local copy" (on purpose) | Checker says **illegal** |
| Docker: `stop` all 3, `start` all 3 | `color=blue` and 20 more keys still there; term 1 → 2 (remembered, not reset) |
| Docker: stop a follower, write 30, start it, then stop another node | The rejoined follower + leader form the majority; all 30 readable, new writes accepted |

---

## What the chapter says (the parts M2 skipped)

DDIA chapter 9 says a consensus algorithm is only correct if it survives **every** combination of failures in its model:
- **Crash-recovery:** a node can stop at any instant and come back later **with its disk, but without its memory**.
- **Asynchronous network:** messages can be lost, delayed for a long time, duplicated (by retries) and arrive out of order.
- **Linearizability** is a property of a **history**: the record of who asked what, when they asked, and when they got the answer. A system is linearizable if every history it can produce could also have happened on one single copy, one operation at a time, with each operation taking effect at some instant between its call and its return.

M2 made Raft correct while nodes stay up and messages either arrive or are cut cleanly. M3 makes it correct under the full model, and **checks** it, instead of hoping.

**The one idea to remember:** *a promise made from memory is only a promise until the power goes out. Write it down first, then say it.*

---

## The big picture

```
          client (Clerk)                 numbers every request: (ClientID, Sequence)
               │
               ▼
        kvraft.Server ──── Propose ───▶ raft.Node ──── persist (disk) ──── then reply
               ▲                            │
               │ ApplyMsg                   │ AppendEntries / InstallSnapshot
               │ (command or snapshot)      ▼        over a network that may drop,
        apply loop ── dedup ── store     other nodes  delay or reorder anything
               │
               └── state too big? ── Snapshot(index, data) ── Raft trims its log
```

M3 added four things around the M2 core, one per task:

| Task | What | Who |
|---|---|---|
| 1 | Persistence: save term, vote, log; restart from disk | Claude: persisters + harness; me: where to call `persist()` |
| 2 | A network that lies (`FaultyTransport`) | Claude |
| 3–4 | Snapshots and `InstallSnapshot` | Claude: index refactor, sending; me: `Snapshot`, `HandleInstallSnapshot`, applying the snapshot |
| 5 | Duplicate detection + kvraft snapshots | me: `isDuplicate`, `applyMessage`; Claude: Clerk, snapshot encoding |
| 6–7 | Linearizability checker + nemesis test | Claude: the search + nemesis; me: `kvStep` (the rules of one box) |
| 8 | Durable `yad-server` | Claude |

---

## Part 1: Persistence — "persist, then speak"

### What must survive a crash

Figure 2 of the Raft paper marks three fields as **persistent**:

| Field | Why it must survive |
|---|---|
| `currentTerm` | Otherwise a restarted node could go back to an old term and accept messages from a dead leader |
| `votedFor` | Otherwise a node could vote for A, crash, restart, and vote for B **in the same term** → two leaders in one term |
| `log` | Otherwise an entry counted as "on a majority" could vanish, and a committed write would be lost |

Snapshots add two more: `snapshotIndex` and `snapshotTerm` (where the snapshot ends, and the term of that last entry).

Everything else (`commitIndex`, `lastApplied`, `nextIndex`, `matchIndex`, the role) is rebuilt after a restart. A node always restarts as a follower that knows nothing is committed past its snapshot, and learns the rest from the leader.

### The rule

**Save to disk before any message that depends on the change leaves the node.** If I vote and then crash before saving, the candidate already counted my vote, but after the restart I don't remember giving it. So in every handler: change the fields → `persist()` → reply.

Where `persist()` is called:
- `HandleRequestVote`: after changing the term or granting a vote.
- `HandleAppendEntries`: after changing the term or the log (once, **after** the append loop, not once per entry: that was my first version, and it wrote the whole log to disk once for every entry).
- `startElection`: after voting for myself.
- `becomeFollower` on a higher term, `Propose`, `Snapshot`, `HandleInstallSnapshot`.

### How it's saved (`persister.go`, Claude wrote this)

- `Persister` interface: `Save(state, snapshot)`, `ReadState()`, `ReadSnapshot()`, `StateSize()`.
- `MemoryPersister` for tests. `Copy()` makes the "disk" a restarted node gets, so the crashed node (whose goroutines may still be finishing) can't write to it any more.
- `FilePersister` for real: one file, `raft-state`, holding both state and snapshot, gob-encoded.
- **Atomic write:** write to `raft-state.tmp`, `fsync` it, then `rename` over the real file. A rename is all-or-nothing, so after a crash the file is either the old version or the new one, never half of each. `TestFilePersisterIgnoresPartialWrite` leaves a broken `.tmp` file behind and checks the node still starts from the last good state.
- State and snapshot are saved **together**, in one rename. If they were two files, a crash between the two writes could leave a log that was trimmed for a snapshot that doesn't exist.

### What M3 changed in `yad-server`

M2's server used a `MemoryPersister`: a restarted process kept its LSM database but forgot its Raft state, so it could vote twice in a term. Now:
- Raft state lives in `<dir>/raft/raft-state`, next to the LSM files in `<dir>`.
- `--max-raft-state` (default 1 MiB) sets when the server snapshots.

---

## Part 2: A network that lies (`faulty.go`, Claude wrote this)

M2's in-memory network could only cut or heal links. Real networks are meaner. `FaultyTransport` wraps any transport and, for each RPC:

| Fault | Default (`raft.Unreliable`) | What it simulates |
|---|---|---|
| Delay | 0–27 ms | Normal network jitter |
| Long delay | 5% of messages, up to 2 s | A congested switch, a GC pause |
| Drop the request | half of the 10% drops | The message never arrived |
| Drop the **reply** | the other half | The handler **ran**, but the sender thinks it failed |

The last one is the nasty one: the follower appended the entries (or granted the vote), but the leader never hears about it and retries. Every handler must be safe to run twice with the same message. That is why `HandleAppendEntries` only truncates on a **conflict**, never just because entries already exist.

Late messages are still delivered (up to 5 s late), so a node can receive an AppendEntries from a leader that was replaced long ago. Terms take care of it: the old term is rejected.

---

## Part 3: Snapshots

### The problem

The log grows by one entry per write, forever. A restarted node would replay every write since the cluster was born, and the Raft state file is rewritten in full on every `persist()`.

### The idea (like I'm five)

My notebook has 10,000 pages of "put x=1, put y=2, delete x…". Instead of keeping them, I take a **photo of the toy box** as it looks after page 9,000, glue it on page 1, and tear out pages 1–9,000. To rebuild the box, start from the photo and replay pages 9,001 onwards.

### Indexes after a snapshot (Task 3)

The log slice no longer starts at index 0. `log[0]` is now a **marker** for the snapshot: its term is `snapshotTerm`, and slice position `i` holds index `snapshotIndex + i`. Every direct `node.log[index]` became a helper:

| Helper | Meaning |
|---|---|
| `lastIndex()` | `snapshotIndex + len(log) - 1` |
| `termAt(index)` | term of entry `index` (works for the marker too) |
| `entryAt(index)` | the entry itself |
| `entriesFrom(index)` | a **copy** of entries `index..end` |
| `truncateFrom(index)` | drop `index..end` |

This refactor came first and on its own, with all tests still green and `snapshotIndex` always 0. Then snapshots only had to change `snapshotIndex`, and every helper did the right thing.

### Taking a snapshot (`Snapshot(index, data)`, I wrote this)

The kvraft server calls it after applying entry `index`, once the Raft state is over the limit.
1. Ignore it if `index <= snapshotIndex` (old news) or `index > commitIndex` (not safe to forget yet).
2. Remember `termAt(index)` **before** trimming (afterwards it's gone).
3. New log = marker `{Term: thatTerm}` + entries after `index`.
4. Set `snapshotIndex` and `snapshotTerm`, then `persistWithSnapshot(data)`.

### Catching up a follower from a snapshot (`InstallSnapshot`)

If a follower needs entry 50 but the leader's log now starts at 900, the leader can't send entry 50. Instead `replicateTo` sees `nextIndex <= snapshotIndex` and calls `sendSnapshotTo` (Claude), which sends the whole snapshot.

**How long may a snapshot take to arrive? (fixed after M9.)** At first the send had a flat 200 ms deadline, and the leader started a new send on every heartbeat (50 ms). That's fine for the small snapshots in the tests, but a follower that needed a 40 MB snapshot could never catch up: every send was cut off at 200 ms, and four more were already queued behind it. Two changes:
- The deadline now grows with the size: `4 × heartbeat + size ÷ 10 MB/s` (`snapshotSendBudget`). 10 MB/s is a deliberately slow link, so a real network finishes well inside it.
- **Only one snapshot is in flight to each follower** (`sendingSnapshot`). Heartbeats that come due while one is being sent don't start another.

`TestALargeSnapshotGetsTimeToArrive` pushes 8 MB through a fake 20 MB/s link (about 400 ms, double the old deadline), and `TestOnlyOneSnapshotIsInFlightToAPeer` fires five sends at once and expects one on the wire.

The follower's side (`HandleInstallSnapshot`, I wrote this):
1. Old term → refuse. Otherwise follow this leader and reset the election timer.
2. Snapshot not newer than what I've already committed → ignore it (it arrived late).
3. If my log has an entry at `LastIncludedIndex` **with the same term**, keep everything after it: those entries are still valid. Otherwise throw the whole log away.
4. New marker, `snapshotIndex/Term`, `commitIndex = lastApplied = LastIncludedIndex`, persist with the snapshot.
5. Put the snapshot in `pendingSnapshot`; the apply loop delivers it to kvraft **before** any later entry.

### Delivering it (`applyCommitted`)

`ApplyMsg` now carries either a command or a snapshot (`SnapshotValid`). The apply loop sends a pending snapshot first, without holding the lock (the same rule as M2: never hold the lock while sending on `applyCh`). kvraft's `installSnapshot` replaces its whole database with the snapshot and its duplicate table with the saved one.

A restarted node with a snapshot on disk sets `commitIndex = lastApplied = snapshotIndex` and queues the snapshot as pending, so the database is rebuilt from the photo, then from the remaining pages as they are committed again.

---

## Part 4: Duplicate detection (Task 5)

### The problem

The client sends "put x=1". The leader commits it, but the reply is lost. The client retries; the new leader commits "put x=1" **again**. With only puts it seems harmless, but between the two copies another client may have written x=2, and the retry silently overwrites it.

### The fix

- Every `Clerk` picks a random `ClientID` and numbers its requests `Sequence` 1, 2, 3…; a retry reuses the same number.
- The server keeps `lastSequence[clientID]` = the highest sequence it has applied for that client.
- `isDuplicate` (I wrote this): a put or delete whose sequence is `<=` the client's last one has already happened. Apply it as a no-op, but still wake the waiter with success, because the write **did** happen.
- **Gets are never deduplicated:** reading twice changes nothing, and the retry should see the latest value.
- `ClientID` 0 means "no deduplication" (old callers, tests).
- `lastSequence` goes **into the snapshot**. Otherwise a node rebuilt from a snapshot would forget which requests it had seen, and apply a retry twice.

This works because each clerk waits for one request before sending the next, so "highest sequence seen" is enough; no need to remember every number.

---

## Part 5: Proving it — the linearizability checker (Tasks 6–7)

### Why tests weren't enough

Every M2 test checked a case someone thought of. Bug #8 in the M2 journal (the vote rule) survived the whole suite because nobody thought of "newer term but shorter log". A checker turns this around: generate histories nobody planned, then ask "could this have happened on one copy?".

### How the checker thinks (Claude wrote the search)

Each operation in the history has a **call** time and a **return** time. The checker looks for **one order** of all operations such that:
1. If A returned before B was called, A comes before B (real time is respected).
2. Replaying them in that order on one copy gives exactly the outputs everyone saw.

It's a search: pick an operation that could go next, apply it, and recurse; on a dead end, undo and try another. Two tricks keep it fast:
- **Memoization:** remember "this set of done operations + this state = dead end", so it never explores the same situation twice.
- **Split by key:** operations on different keys never affect each other, so each key is checked on its own (a 1,000-operation history checks in well under a second).

An operation whose reply never came (a put that timed out) gets return time "infinity": it may take effect anywhere after its call, or never.

### The rules of one box (`kvStep`, I wrote this)

| Operation | Allowed? | Box afterwards |
|---|---|---|
| put v | always | holds v |
| delete | always | empty |
| get → (v, found) | only if it matches the box | unchanged |

Only a **get** can make a history illegal. Puts and deletes always "succeed"; what they did only shows in later reads.

My first version accepted everything: an empty `case "get":` above `default:` does nothing in Go (cases don't fall through), and every path ended in `return true`. The 7 "illegal history" tests failed, which is exactly what they're for: **a referee that always says yes is useless, and the tests prove ours isn't.**

### The nemesis test (`linearizable_test.go`, Claude wrote this)

- 5 servers on the unreliable network, `MaxRaftStateBytes` 1000 (so snapshots happen all the time).
- 5 clients loop on random put / get / delete over 5 keys, with unique values (`client3-41`), recording every call and return.
- Every 300–800 ms the nemesis does one of: split the cluster in two random groups, heal, crash a node (at most 2 at a time), restart crashed nodes.
- After 10 s (2 s in CI with `-short`): restart everyone, heal, let the clients finish, check.

**Result:** 5 runs out of 5 linearizable. It found **no bugs** in the M2 + M3 code.

### Proving the test can fail

A green test proves something only if it can go red. `TestCheckerCatchesBrokenServer` turns on `unsafeLocalReads`: any server answers a get from its own database, without going through the log. That's a real, common mistake ("reads are cheap, let followers answer them").

The first version **wasn't caught** in 5 attempts. The reason: my Clerk only switches server after an error, so it sits on the leader and almost never reads from a lagging follower. In the broken test, reads now go to a random replica, like a load-balanced client. After that: **illegal on the first attempt, every run.**

**Lesson:** the bug only showed up when the clients behaved realistically. A checker is only as good as the histories you feed it.

---

## How it was tested

| Layer | Tests | What they prove |
|---|---|---|
| Persisters | `FilePersister` round trip, partial write ignored, `Copy` independent | The disk part works and is crash-safe |
| Persistence | `TestPersistBasic/More`, vote and log survive restart, `TestFigure8` with crashes | Restarted nodes keep their promises |
| Faults | drop rate, reply lost after the handler ran, late delivery | The lying network lies as designed |
| Raft under faults | `TestUnreliableAgree`, `TestFigure8Unreliable`, `TestUnreliableChurn` | Agreement survives loss, delay and reordering |
| Snapshots | trim, ignore old, install (keep suffix / discard conflict), restart, crash, unreliable | Followers catch up from a photo; restarts use it |
| kvraft | duplicate applied once, ClientID 0 never deduped, snapshot size bounded, restart all | The store above Raft is correct too |
| Checker | 11 hand-written histories (7 illegal) + 1,000-op histories | The referee says yes and no correctly, fast |
| Nemesis | `TestLinearizableUnderFaults`, `TestCheckerCatchesBrokenServer` | The whole system, under chaos, behaves like one copy |
| Processes | `TestClusterKillLeader`, `TestClusterRestartFollower`, `TestClusterRestartAll` | Real binaries, real files, real `kill` |

The Raft suite passes `-count=5` with `-race`; the nemesis test passes `-count=5`; the process tests pass `-count=3`.

---

## Bugs I hit (and what each taught me)

1. **`persist()` inside the append loop.** Correct, but it rewrote the whole log to disk once **per entry**: n entries → n full writes. Moved after the loop. **Lesson:** "persist before replying" only says *when the reply leaves*, not *after every line*.
2. **`Snapshot` accepted an index past `commitIndex`.** I only checked `index <= snapshotIndex`. Forgetting entries that might still be overwritten by a new leader would make them impossible to fix. Added `|| index > commitIndex`.
3. **Forgot `snapshotTerm = newTerm` in `Snapshot`.** The marker was right, but `snapshotTerm` was stale. It's what the leader sends as `PrevLogTerm` at the snapshot boundary and as `LastIncludedTerm` in InstallSnapshot, so followers would have been told the wrong term.
4. **The marker in `HandleInstallSnapshot` used `LastIncludedIndex` as its term.** Same kind of slip as #3: an index where a term belongs. Both are `int`, so Go couldn't tell me. **Lesson:** two fields of the same type next to each other are a trap; the tests at the boundary caught both.
5. **Installed the snapshot in Raft but never delivered it to kvraft.** Raft said "everything up to 900 is applied", but the database never saw the photo. Added `pendingSnapshot`, delivered first by the apply loop. Same lesson as M2 bug #3: "mark done" and "do it" must both happen.
6. **`kvStep`: empty `case "get":` + `return true` at the end.** Go cases don't fall through, and the final `return true` accepted everything. Caught by the 7 illegal-history tests.
7. **(Claude) The broken-server test couldn't catch the broken server** until reads went to random replicas. See Part 5.

---

## What surprised me

- **Restarting is harder than crashing.** A dead node is simple; a node that comes back with half its memory is where the bugs are. "Persist, then speak" is one sentence that prevents a whole class of them.
- **A lost reply is worse than a lost request.** The work happened, but nobody knows. Idempotent handlers and duplicate detection both exist because of it.
- **Snapshots touch everything.** The feature is "throw away old pages", but it changed indexes everywhere, added a new RPC, a new kind of apply message, and a new thing to save in the duplicate table.
- **The checker found nothing, and that's still the result.** 3,000+ operations under chaos with zero illegal histories is evidence; "the tests I wrote pass" isn't.
- **An isolated node inflates its term.** In the Docker demo a restarted container couldn't reach anyone for about a second while its network came up. It kept running elections alone (term 17 → 22), and when it reconnected its big term forced one extra election. Nothing was lost, but the leader was replaced for no reason. **Pre-vote** fixes this: ask "would you vote for me?" before bumping the term.
- **The test of the test was the one that failed first.** Without `TestCheckerCatchesBrokenServer`, I'd have trusted a nemesis test that couldn't see stale reads from followers.

---

## Limits (on purpose), and what's next

- **Fixed membership:** still 3 (or 5) known nodes. Adding or removing a node safely (joint consensus) is in the backlog.
- **Snapshots are sent in one message** and built by scanning the whole database. Fine for megabytes, not for gigabytes; chunked transfer is in the backlog. (The send deadline now scales with the snapshot's size, see above, so tens of megabytes do get through.)
- ~~**No pre-vote**~~: fixed right after M3, see [ch09-prevote.md](ch09-prevote.md).
- **Every read goes through the log:** correct, but slow. Read-index / leases are the next optimization, and the nemesis test is ready to check them.
- **The whole Raft state file is rewritten on every `persist()`**; a real system appends to a write-ahead log.
- **`Scan` still isn't available over the cluster.**
- **Next (M4):** deploy it like a real service: a local Kubernetes cluster (kind) built with OpenTofu, a StatefulSet per node, and Prometheus/Grafana dashboards.

---

## Glossary

| Word | Meaning |
|---|---|
| Persistent state | Fields that must be on disk before replying: term, vote, log (+ snapshot index/term) |
| Volatile state | Rebuilt after restart: commitIndex, lastApplied, nextIndex, matchIndex |
| Atomic write | tmp file + fsync + rename: after a crash you see the old or the new version, never half |
| Crash-recovery | Failure model where a node stops at any instant and returns with its disk but not its memory |
| Snapshot | A photo of the database at log index N, so entries 1..N can be thrown away |
| Marker entry | `log[0]` after a snapshot: carries `snapshotTerm` so consistency checks still work at the boundary |
| InstallSnapshot | RPC a leader uses when a follower needs entries it no longer has |
| Idempotent | Safe to do twice: the second time changes nothing |
| ClientID / Sequence | Client's random name + request number; used to apply each write once |
| History | Record of every operation: input, output, call time, return time |
| Linearizable history | One that could have happened on a single copy, one operation at a time, within each call/return window |
| Model / step function | The rules of one copy (`kvStep`): given a state and an operation, is the output allowed and what's the new state |
| Nemesis | The test's chaos agent: partitions, heals, crashes, restarts |
| Stale read | A read that returns a value older than one already acknowledged before the read began |
