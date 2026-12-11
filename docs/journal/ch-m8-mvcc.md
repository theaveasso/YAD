# M8 — Versions, snapshots and write skew

*Milestone: M8 · Date: 2026-12-11 · DDIA ch 7 (transactions: snapshot isolation, lost updates, write skew, serializability)*

## The result

- **Every write makes a new version.** A key is no longer overwritten: each put or delete adds a version stamped with its shard's **commit timestamp**, and old versions are vacuumed once no snapshot can read them.
- **Single-shard transactions.** A client begins a transaction, reads one consistent **snapshot**, buffers its writes, and commits them all at once as **one Raft entry**. Two transactions that write the same key can't both commit: the **first committer wins**, the second gets `write_conflict`.
- **The write-skew demo.** Two doctors are on call; each checks "two are on call" and takes only themselves off. Under **snapshot isolation** both commit and nobody is on call. Under the stricter **serializable** mode, the second commit is refused (`read_conflict`) and one doctor stays on call. Same code, one flag:

```text
$ go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo write-skew
== snapshot isolation ==
  setup: alice and bob are both on call
  alice: begin, sees 2 on call, so they go off call
  bob: begin, sees 2 on call, so they go off call
  alice: commit -> committed
  bob: commit -> committed
  afterwards: 0 on call; WRITE SKEW: nobody is on call, although each transaction checked the rule
== serializable ==
  setup: alice and bob are both on call
  alice: begin, sees 2 on call, so they go off call
  bob: begin, sees 2 on call, so they go off call
  alice: commit -> committed
  bob: commit -> aborted (read_conflict)
  afterwards: 1 on call; the rule "at least one doctor on call" held
```

![Write skew under snapshot isolation, prevented by the serializable check](../images/write-skew.svg)

On the kind cluster, from `make down` (42 s) + `make up` (6 min 56 s, two groups + controller) on the final code (after the review fixes), the whole e2e suite passed (8 of 8, 363 s), the two new tests included:

| Test | Result |
|---|---|
| `TestE2EWriteSkewDependsOnIsolation` (through `127.0.0.1:8080`) | snapshot isolation: both commit, 0 on call; serializable: bob aborted `read_conflict`, 1 on call |
| `TestE2EBankTransfersSurviveLeaderKill`: 8 accounts, 4 transfer clients, 2 counter clients, 2 auditors for 40 s; the leader pod of the bank's group (shard 3 on group 2) deleted at +15 s (term 6 → 7) | 389 commits, 326 `write_conflict` aborts, 0 unknown outcomes; **215 audits, every one saw 800**; final total 800; counter 135 = 135 acknowledged increments; Prometheus saw up to 405 commits per minute |
| Every M4–M7 e2e test, now on versioned data | chaos: 3667 operations, checker `ok`; wiped node restored from S3 at index 2420 and caught up in 9 s; add-group: 3675 operations, checker `ok`, settled 36 s after `make add-group`; shard installs of 146–303 stored versions took 11–12 ms (earlier run) |

Three earlier from-zero runs (before the review fixes below) were also 8 of 8.

- In-process, on the M3 unreliable transport, with replicas crashed and partitioned, the bank shard's **leader** crashed every 0.7 s and the shard **moved between groups twice**: 146 commits, 135 aborts, 188 audits, all 800; counter 50 within [48 acknowledged, 48 + 6 unknown]. With first-committer-wins switched off, the same workload's audits see 783 and 815 within two seconds.
- `go test -race -short ./...`: 40 new tests; the kvraft package takes 88 s under `-race` (was 66 s).

---

## Versions instead of overwrites (MVCC)

Like I'm five: instead of rubbing out the number on the whiteboard and writing a new one, you write the new number **underneath** with the time next to it. Anyone who wants to know "what did the board say at 10 o'clock" reads the last line written before 10. Nobody has to wait for anybody.

DDIA calls this **multi-version concurrency control**. M7 already stored every key as `shard | key | ^timestamp`, with the timestamp always 0. M8 puts real timestamps there:

```
shard 5 | {ward}alice | ^14   ->  [1]"off"     newest first, because the timestamp is inverted
shard 5 | {ward}alice | ^12   ->  [1]"on"
shard 5 | {ward}alice | ^3    ->  [2]          a tombstone: deleted at 3
```

The first byte of each stored value says what it is: `1` = a value follows, `2` = a tombstone (the key was deleted at that time). A delete is a version too, otherwise a reader at an older snapshot couldn't tell "deleted later" from "never existed".

Because newer versions sort first, "what was the value at time T" is **one seek**: jump to `storageKey(shard, key, T)` and take the first entry that still belongs to this key.

```go
func (server *Server) visibleVersion(shard int, key []byte, snapshot uint64) (value []byte, commitTs uint64, found bool, err error) {
	pair, exists, err := firstInRange(server.store, storageKey(shard, key, snapshot), keyVersionsEnd(shard, key)) // first version at or before the snapshot
	if err != nil || !exists {
		return nil, 0, false, err                         // the key had no version yet at that time
	}
	_, _, commitTs, err = parseStorageKey(pair.Key)          // which version did we land on?
	if err != nil {
		return nil, 0, false, err
	}
	value, tombstone := decodeVersion(pair.Value)            // strip the 1-byte header
	return value, commitTs, !tombstone, nil                  // a tombstone is "not found", but its timestamp still counts
}
```

`keyVersionsEnd` is the key's prefix followed by the largest possible timestamp bytes and one more byte, so the range covers every version of `{ward}alice` and nothing of `{ward}alice2`.

That seek needed something the LSM engine didn't have: its `Scan` walked the whole store from the first key and skipped until `start`. M8 adds `Seek` to the memtable (the skiplist descends to the first key ≥ start, like a `Get`) and to SSTables (the sparse index finds the right 16-entry block), and `DB.First(start, end)` returns the first live key in a range. Without it every `Get` would have merged the whole store inside the apply loop.

### Plain operations didn't change meaning

`PUT /kv/k` is now a one-key write at a new timestamp; `GET /kv/k` reads the newest version, still through the Raft log. So the linearizability checker and every M3–M7 test run unchanged, and they all pass.

## Where the timestamps come from

Like I'm five: each shelf has its own ticket roll. Every time someone changes a book on that shelf, they tear off the next ticket and staple it to the change. When the shelf moves to another librarian, the ticket roll moves with it.

Each shard has a **clock**, a counter in the group's state: a write applied to the shard gets `clock + 1`, and the clock becomes that number.

```go
func (server *Server) writeVersions(shard int, writes []TxnWrite) (uint64, error) {
	txnState := &server.state.Txn[shard]
	commitTs := txnState.Clock + 1                       // one timestamp for the whole transaction
	puts := make([]kv.KV, 0, len(writes))
	for _, write := range writes {
		puts = append(puts, kv.KV{Key: storageKey(shard, write.Key, commitTs), Value: encodeVersion(write.Value, write.Delete)})
	}
	if err := writeAll(server.store, puts, nil); err != nil { // one LSM batch: one WAL write, one disk sync
		return 0, err
	}
	txnState.Clock = commitTs
	return commitTs, nil
}
```

Why not the alternatives:

| Option | Why not |
|---|---|
| Raft log index | Two groups' indexes mean nothing to each other, and shards move between groups. The new owner's index could be *lower* than the timestamps of the versions it just received. |
| Wall clock / hybrid logical clock | Needed when transactions span machines. M8 is single-shard (the spec), so one counter per shard is enough and is exactly the same on every replica. |
| A counter per shard | **Chosen.** It's part of the replicated state (it changes only when a log entry is applied), so every replica stamps the same versions. |

I learned why the clock **must** move with the shard the hard way, before writing any transaction code. The first version of MVCC moved the versions but not the clock. The M7 tests that move shards under a workload immediately went **illegal**: the new owner started its clock at 0, wrote "x = 5" at timestamp 1, but the moved versions had timestamps up to 40, so a read returned an older value as the newest. Now the fetch payload carries the clock, and `install-shard` sets it.

## Snapshot isolation

Like I'm five: when you start your homework you take a photo of the whiteboard and only ever look at the photo. Others can keep writing on the board; your photo doesn't change. When you're done, you hand in your answers all at once.

DDIA ch 7: under snapshot isolation, a transaction reads from a **consistent snapshot** (everything committed before it started, nothing after), and its own writes become visible all at once when it commits. YAD's transactions:

| Step | Request | What happens on the server |
|---|---|---|
| begin | `POST /txn/begin?key={ward}alice` | goes through the log (like a `GET`) and answers the shard and its clock: `{"shard":5,"snapshot":12}` |
| read | `GET /kv/{ward}bob?shard=5&snapshot=12` | the newest version of `{ward}bob` at or before 12, **without a log entry** |
| write | nothing | the client keeps it in memory |
| commit | `POST /txn/commit` with the snapshot, the writes (and, if serializable, the keys it read) | **one log entry**, checked and applied on every replica |

### Why a snapshot read needs no consensus

A `GET` goes through the Raft log so that a stale leader can't answer with old data. A snapshot read doesn't need that: once a replica's shard clock is at 12 or more, the versions with timestamps ≤ 12 **never change again** (new writes get 13, 14, …). So any replica that has applied up to 12 gives the same answer, even a deposed leader, because its state is a prefix of the same log. The server only checks:

```go
func (server *Server) snapshotGet(command Command) ([]byte, error) {
	shard := command.Shard
	if shardctrl.ShardOf(command.Key) != shard {
		return nil, ErrCrossShard          // 400: another shard's clock means nothing here
	}
	server.stateMu.RLock()
	defer server.stateMu.RUnlock()
	if !server.state.serves(shard) {
		return nil, ErrWrongGroup          // 409: the router finds the right group
	}
	txnState := server.state.Txn[shard]
	switch {
	case command.Snapshot > txnState.Clock:
		return nil, ErrSnapshotAhead       // 503: this replica hasn't applied that far yet, try again
	case command.Snapshot < txnState.Watermark:
		return nil, ErrSnapshotTooOld      // 410: the versions it needs were vacuumed
	}
	...                                    // visibleVersion(shard, key, snapshot)
}
```

### No transaction state on the server

The server never remembers an open transaction: the snapshot number travels with every read, and the writes travel with the commit. That made two hard questions easy:

- **Leader change in the middle of a transaction?** Nothing was lost; the next read or the commit goes to the new leader, which has the same versions.
- **Shard move in the middle of a transaction?** The versions, the clock and the watermark move with the shard, so the new owner can answer the old snapshot and check the commit against the same history. `TestTransactionSpansAShardMove` begins a transaction at the old owner, overwrites a key, moves the shard with the controller, then at the new owner: the snapshot read still returns the old value, a commit over the overwritten key is refused, and a commit to another key succeeds with a timestamp above the old clock. Its negative control drops the clock on install, and the same test fails.

The cost: a client that crashes never commits (fine), and the transaction's own writes aren't on the server, so the client library returns its buffered writes when the transaction reads them back (read-your-own-writes).

## First committer wins (no lost updates)

Like I'm five: two kids copy the score "10" from the board, each adds 1 and walks up to write "11". If both write, one point is lost. The rule: when you walk up, check whether anyone changed the score after you copied it. If they did, you start over.

DDIA calls this the **lost update** problem; snapshot isolation databases (PostgreSQL's repeatable read, Oracle) prevent it with "first committer wins". In YAD the commit is one log entry, so "first" simply means "earlier in the log". At apply time:

```go
func (server *Server) commitConflict(command Command) (string, error) {
	txnState := server.state.Txn[command.Shard]
	switch {
	case command.Snapshot > txnState.Clock:
		return AbortInvalidSnapshot, nil     // a snapshot from the future: not one this shard gave out
	case command.Snapshot < txnState.Watermark:
		return AbortSnapshotTooOld, nil      // a vacuumed tombstone could hide a conflict, so refuse
	}
	for _, write := range command.Writes {
		if changed, err := server.changedSince(command.Shard, write.Key, command.Snapshot); changed || err != nil {
			return AbortWriteConflict, err   // someone committed this key after my snapshot: they were first
		}
	}
	if command.Isolation == IsolationSerializable {
		for _, key := range command.Reads {  // the stricter mode, below
			if changed, err := server.changedSince(command.Shard, key, command.Snapshot); changed || err != nil {
				return AbortReadConflict, err
			}
		}
	}
	return "", nil
}
```

`changedSince` is "is the newest version of this key newer than my snapshot?", one seek. A plain `PUT` counts too: a transaction that read `x`, while somebody else did `PUT x`, can't overwrite it.

An abort is an **answer**, not an error: HTTP 200 with `{"committed":false,"reason":"write_conflict"}`. Not 409, because 409 already means "wrong group, re-route" to the router and the client, and an abort would have been retried for 2 seconds (a test checks it comes back at once).

### A retried commit must not abort itself

M3 made retries exactly-once with a per-client sequence number. A commit needs more: if the answer "committed" is lost and the client retries, the retry would find its *own* versions newer than its snapshot and report `write_conflict`, for a transaction that actually committed. So each shard remembers, per client, the outcome of its last commit, and a retry with the same sequence number gets that outcome back. This table moves with the shard too, together with the clock and the watermark:

```go
type shardTxnState struct {
	Clock     uint64                   // last commit timestamp in this shard
	Watermark uint64                   // snapshots below this can't be read any more
	Outcomes  map[uint64]CommitOutcome // client -> its last commit's outcome, for retries
}
```

## Write skew, and the stricter mode

Like I'm five: two doctors are on call and the rule is "at least one". Alice looks at the rota: two on call, so she can go home. At the same moment Bob looks: two on call, so he can go home. They wrote down **different** names, so nobody's writing clashed, and both went home.

That's DDIA's **write skew**: each transaction reads something, decides based on it, and writes something *else*. Snapshot isolation only checks writes against writes, so it can't see it. The picture at the top shows the exact interleaving the tests use.

DDIA gives a few ways out: make the conflict a write ("materialise" it), lock what you read (`SELECT … FOR UPDATE`), or make the database **serializable**. YAD's `serializable` mode is the smallest version of the last one: **the commit also checks the keys the transaction read**. If any of them got a newer version after the snapshot, the transaction decided on stale information, and it aborts with `read_conflict`. The client library sends the keys it read with the commit (FoundationDB does the same with "read conflict ranges").

Why that's enough here: every committed transaction's reads were still the newest versions at the moment its commit entry was applied, so it behaves exactly as if it had run alone, all at once, at that point in the log. That is a serial order. (Read-only transactions read one snapshot, which is a prefix of that order, so they don't need checking and don't send a commit at all.) One catch: isolation is chosen per transaction, so the guarantee holds only when **every** transaction that writes those keys is serializable. If alice commits as serializable first and bob commits under snapshot isolation, bob's commit only checks the key he wrote, and the skew is back (`TestMixedIsolationStillAllowsWriteSkew`). It also only works because YAD's transactions read single keys. With range reads ("all doctors on call"), a new row in the range would be a **phantom** that no read key covers.

What it is not: DDIA's **serializable snapshot isolation** (SSI), which tracks who read what that someone else later wrote and only aborts the dangerous patterns. Mine aborts on *any* overwritten read, so it aborts more often. Full SSI, and serializability across shards, are M9c.

| Isolation | Checks at commit | Lost update | Write skew |
|---|---|---|---|
| `snapshot` (default) | written keys unchanged since the snapshot | prevented | **happens** |
| `serializable` | written **and read** keys unchanged since the snapshot | prevented | prevented, if every writer of those keys is serializable too |

## Garbage: the watermark and the vacuum

Like I'm five: the whiteboard fills up with old lines. Once you're sure nobody is still holding a photo older than 30 seconds, you can rub out every line nobody's photo can see.

Every write adds a version, so versions pile up. The rules:

1. Every second the **leader** writes down each shard's clock. Every 5 s it proposes `advance-watermark` with the clocks it saw **30 s ago** (only if one moved).
2. Applying it (on every replica, from the log, so all replicas keep the same versions) raises each shard's watermark and, for every key, deletes every version older than the newest one at or below the watermark, and that one too if it's a tombstone. One entry looks at **at most 1024 stored versions** per shard; where it stopped (the last key, and whether that key already kept its version) is part of the shard's replicated state, so the next entry carries on from there, and the leader proposes one every second until the pass reaches the end of the shard. The apply loop holds the state lock while it vacuums, so an unbounded pass over a big shard would stall every write and snapshot read of the group; a chunk keeps each entry short.
3. A snapshot below the watermark gets 410 "snapshot too old" (PostgreSQL has the same error name).

```go
for _, pair := range pairs {                              // up to 1024 pairs of one shard, sorted: key by key, newest version first
	_, userKey, commitTs, err := parseStorageKey(pair.Key)
	...
	if !bytes.Equal(userKey, currentKey) {
		currentKey, keptOneAtOrBelow = userKey, false     // next key
	}
	if commitTs > txnState.Watermark {
		continue                                          // newer than the watermark: some snapshot may need it
	}
	if keptOneAtOrBelow {
		garbage = append(garbage, pair.Key)               // hidden behind a newer version that every snapshot sees
		continue
	}
	keptOneAtOrBelow = true                               // the version every snapshot at the watermark sees
	if _, tombstone, _ := decodeVersion(pair.Value); tombstone {
		garbage = append(garbage, pair.Key)               // "deleted" and nothing older is left: same as no version at all
	}
}
```

So a transaction younger than 30 s never sees "too old". Shards that are moving (pulling or handoff) are skipped, so a frozen handoff copy stays identical on every replica. A new leader has no samples yet, so it waits 30 s before its first vacuum: safe, just later.

The watermark also guards commits: a commit whose snapshot is below the watermark is refused, because a vacuumed tombstone (deleted at 15, snapshot 10, watermark 20) would otherwise make "has this key changed since my snapshot?" answer "no".

## One shard per transaction: hash tags

Hash partitioning scatters keys over 12 shards, so `alice` and `bob` almost never share one. Redis Cluster's answer: if a key has `{something}` in it, only `something` is hashed. `{ward-7}alice` and `{ward-7}bob` are always in the same shard, and a transaction can use both. Keys without braces keep the shard they had in M7.

```go
func hashTag(key []byte) []byte {
	open := bytes.IndexByte(key, '{')
	if open < 0 {
		return key                         // no tag: hash the whole key, as in M7
	}
	length := bytes.IndexByte(key[open+1:], '}')
	if length <= 0 {
		return key                         // "{}" or no closing brace: whole key
	}
	return key[open+1 : open+1+length]     // the first non-empty {tag}
}
```

A transaction that touches a key of another shard is refused before anything is written (`400`, `ErrCrossShard`), by the client library and again by the server.

## The tests

| Test | What it proves |
|---|---|
| `TestFirstCommitterWins`, `TestPlainPutAfterTheSnapshotIsAConflictToo` | lost updates are refused, the first commit in the log wins |
| `TestWriteSkewHappensUnderSnapshotIsolation` / `TestSerializablePreventsWriteSkew` | the two doctors over HTTP on a 3-node cluster, deterministic interleaving: 0 on call under SI, 1 under serializable |
| `TestRetriedCommitReturnsTheOriginalOutcome` | a retried commit gets its original outcome (committed or aborted), and writes one version |
| `TestVacuumKeepsWhatSnapshotsCanSee` | after vacuuming, every read at or above the watermark returns what it returned before |
| `TestTransactionSpansAShardMove` (+ negative control) | a transaction survives a shard move; dropping the moved clock breaks it |
| `TestBankTransfersKeepTheTotalUnderFaults` | below |
| `TestBankCatchesLostUpdatesWithoutConflictCheck` | the same workload with first-committer-wins switched off: audits see the total change (e.g. 783, 815 instead of 800) |
| `TestE2EWriteSkewDependsOnIsolation`, `TestE2EBankTransfersSurviveLeaderKill` | the same against the kind cluster through `127.0.0.1:8080` |

**The bank** (`internal/txnworkload`): 8 accounts with 100 each, all under the tag `{bank}`. Four clients move random amounts between two random accounts (begin, read both, write both, commit). Two clients increment a counter (read, write +1, commit). Two **auditors** read all 8 accounts at one snapshot and check the total is 800. The invariants:

| Invariant | Breaks if |
|---|---|
| every audit sees 800 | a transaction's writes became visible one at a time, or a snapshot mixed old and new versions (dirty or skewed reads) |
| the final total is 800 | a transfer was half-applied or applied twice |
| acknowledged increments ≤ counter ≤ acknowledged + unknown | an increment was lost (two read-modify-writes both committed) or applied twice |

In-process it runs on the M3 unreliable transport, for 8 s, with the nemesis crashing and partitioning replicas, a second killer that crashes the bank shard's **leader** every 0.7 s, and the controller moving the bank's shard to the other group twice. One run: 146 commits, 135 `write_conflict` aborts, 11 unknown outcomes, 188 audits all at 800, counter 50 (48 acknowledged + 6 unknown), 19 leader kills, 2 moves.

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| The M7 move tests went illegal as soon as versions existed | The new owner of a shard started its clock at 0, so its new writes got timestamps *below* the versions it had received, and "newest" was wrong | The clock moves with the shard (fetch payload, `install-shard`), reset by `delete-shard`. That's also why the transaction state moved in Task 2, not Task 4 as planned |
| A snapshot read at "the newest possible snapshot" in my own test failed with "snapshot ahead" | Correct behaviour: a snapshot can't be newer than the shard's clock. My test was wrong | The test reads the newest value with a plain `GET` |
| CI: `DATA RACE` in the in-process harness | My leader killer and the M7 nemesis could crash or restart the same replica at the same time | `crash` and `restart` are serialised and do nothing if the replica is already down / up |
| `TestTransactionSpansAShardMove` once saw the shard on the old group after `waitSettled` | `shardctrl.Client.Latest` returns the highest config among the **first majority** of controller replicas to answer, which can miss a config the leader applied a moment ago (an M7 behaviour; it also makes two shardctrl tests flaky under load) | The test waits until the config it expects is the settled one (and `Latest` got a fix, next rows) |
| Review: one request, `POST /txn/commit {"shard":99}`, would have crashed every replica | A commit with no writes had no key to check, so nothing compared its shard with 12; it went into the log and the apply loop indexed shard 99, and panicked again on every replay | A commit needs a shard in range, at least one write and a known isolation; the server refuses it with 400 before the log and again at apply |
| Review: a restarted pod would have aborted commits that had committed | Pods keep their LSM disk. A pod restarted before its group's first Raft snapshot replays the log from entry 1 with the clock at 0, over a store that already holds the later versions. The commit check asked "newest version in the store", saw its own future write, and said `write_conflict`: the replica silently diverged | Every "newest" read and commit check reads at the shard's **applied clock**, not the newest thing on disk, and Raft snapshots and shard transfers leave out versions above the clock. `TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes` failed before the fix. The bank test now also checks, at the end, that the live replicas hold the same clock and versions |
| Review: one advance-watermark entry scanned a whole shard while holding the state lock | The vacuum loaded every version and value of the shard on the apply path, so a big shard would stall all writes and snapshot reads of the group | At most 1024 stored versions per entry, with a replicated cursor; `TestVacuumReadsABoundedChunkPerLogEntry` counted 1536 pairs and a full scan in one entry before the fix |
| Review: M7 data would have been misread, not refused | `decodeVersion` took any first byte, so M7's `hello` read as `ello`, and an M7 snapshot passed `CheckSnapshot` | Unknown header bytes are an error; snapshots carry a format number and an old one is refused (the server won't start on it); with no Raft snapshot the server starts from an empty store, so a replay is exact |
| Review: a commit without a client ID could be applied twice | After a 421 retry the router sent it again; with no client ID nothing recognised the duplicate, and the client heard `write_conflict` for a commit that had happened | `/txn/commit` needs `X-Client-Id` (400 without) |
| The kvraft package failed now and then under `-race` | Floors: the bank test once finished only 14 transfers (floor 30) and the sharded checker test 37 operations (floor 50), with leaders killed every 0.7 s | Both tests keep versions 1 s instead of 30 s (smaller Raft snapshots), floors rescaled to 15 and 30; 4 clean `-race` runs of the package afterwards |
| A design trap I avoided after review: aborts as HTTP 409 | 409 means "wrong group" to the router and the client, which retry it | Aborts are 200 with a JSON outcome; a test checks an abort comes back in under a second through a follower |
| The `{gc}` vacuum test failed: "still 20 versions" | It checked the version count the moment the old snapshot became "too old"; the first watermark only covered part of the writes | Wait until both are true |
| CI: `TestControllerJoinThroughAnyReplica` failed twice in a row | The same `Latest` behaviour: a client joined through the leader, then asked `Latest`, and the first two replicas to answer hadn't applied the join yet. The longer kvraft tests made CI busier, so it showed up | `Latest` also waits for the last known leader's answer (still at most 500 ms), so a client always sees the configs it made itself |
| One CI run: `TestShardedLinearizableUnderMigration` finished only 40 operations (floor 50) | Not M8: under `-race` the M7 code itself does 43–470 operations per run (16 runs measured on both versions) | Left alone; it's the same kind of floor flake as M6's `TestRemoteClientsAreLinearizableUnderPartitions` |

---

## Limits (on purpose), and what's next

- **Single shard only.** Keys of a transaction must share a shard (use a `{tag}`). Transactions across shards need a shared clock (timestamp oracle or hybrid clocks) and two-phase commit (M9+).
- **`serializable` is the simple kind**: point reads only (no range reads, so no phantoms to catch), and it aborts on any overwritten read, more often than real SSI (M9c).
- **Transactions live 30 s** (`VersionRetention`). Longer ones get 410 on their reads.
- **Transaction keys and values are text** (the commit body is JSON). Plain `PUT`/`GET` still take any bytes.
- **Snapshot reads go to the leader**, through the M7 router, although any replica that has applied the snapshot could answer (M9b, follower reads).
- **Versions make data bigger.** Every write within the last 30 s keeps a version, and all of them go into Raft snapshots, S3 and shard moves. Fine at these sizes.
- **No upgrade in place from M7**: M7's values have no version header, and keys with `{braces}` move to another shard. `make down && make up`. M8 refuses an M7 Raft or S3 snapshot (it has no format number) and refuses a stored value whose first byte isn't 1 or 2, instead of reading `hello` as `ello`.
- **The vacuum is paced**: 1024 stored versions per shard per log entry, about one entry a second while a pass runs, so a shard with a million versions takes some 15 minutes per pass.
- `shardctrl.Client.Latest` can still be one config behind for a client that hasn't talked to the leader yet (it takes a majority's answers). Routers and the migration loop just try again later.
- **Next (M9a): a change stream (CDC)** of committed versions.

---

## Glossary

| Word | Meaning |
|---|---|
| MVCC | Keeping several versions of each key, each stamped with the time it was committed |
| Snapshot | "The database as it was at time T": for each key, the newest version at or before T |
| Commit timestamp | The shard clock value a transaction's writes are stamped with |
| Snapshot isolation | Read one snapshot, commit all writes at once, refuse a commit whose written keys changed since the snapshot |
| Lost update | Two read-modify-write cycles on one key, one overwriting the other's result |
| Write skew | Two transactions read the same facts and write *different* keys, together breaking a rule each checked |
| First committer wins | Of two conflicting transactions, the one that commits first succeeds and the other aborts |
| Serializable | The outcome is the same as running the transactions one at a time in some order |
| Watermark | The oldest snapshot that may still be read; versions only older snapshots could see are vacuumed |
| Tombstone | A version that says "deleted at this time" |
| Hash tag | `{tag}` in a key: only the tag decides the shard |
