# M9c — Serializable for real: range scans, phantoms and a history checker

*Milestone: M9c · Date: 2026-12-12 · DDIA ch 7 (phantoms, serializable snapshot isolation, "pessimistic versus optimistic concurrency control") · Fekete et al., "A read-only transaction anomaly under snapshot isolation" · Adya, "Weak consistency" (direct serialization graphs)*

## The result

- **Transactions can scan.** `txn.ScanPrefix("{rooms}room-1/12:00/")` (CLI `scan <prefix> [limit]`, HTTP `GET /txn/scan`) returns the keys in a range as they were at the transaction's snapshot, with its own buffered writes applied.
- **`serializable` now catches phantoms.** Two people each check "is room 1 free at 12:00?" with a scan, see nothing, and book it under their own key. No key either of them read was overwritten, so M8's check let both through. Now the commit also checks the **ranges** a transaction scanned against everything committed since its snapshot, and the second booking aborts with `read_range_conflict`:

```text
$ go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo phantom
== snapshot isolation ==
  alice: begin, finds 0 bookings for room 1 at 12:00, so books it
  bob: begin, finds 0 bookings for room 1 at 12:00, so books it
  alice: commit -> committed
  bob: commit -> committed
  afterwards: 2 bookings; PHANTOM: the room is double-booked, although each transaction checked it was free
== serializable ==
  alice: begin, finds 0 bookings for room 1 at 12:00, so books it
  bob: begin, finds 0 bookings for room 1 at 12:00, so books it
  alice: commit -> committed
  bob: commit -> aborted (read_range_conflict)
  afterwards: 1 bookings; the rule "one booking per room and hour" held
```

![A phantom booking, and how the range check catches it](../images/phantom.svg)

- **Serializability is checked by a checker, not by me.** `internal/serialcheck` builds Adya's serialization graph of a history (who must come before whom) and looks for a cycle. 30 seeded random histories of 300 steps each (6 keys, up to 4 transactions open at once, point reads, scans and writes) run through one server: **no cycle under `serializable`; a cycle in 30 of 30 under snapshot isolation and in 29 of 30 with only the range check switched off**, every one of those through a scan.
- **One flag makes the whole history serializable, for clients that report every read** (`RemoteTxn` does). `--min-isolation serializable` refuses snapshot-isolation commits, so every writer is checked. That closes M8's "only if every writer is serializable" caveat for clusters that want it. A value read with `GET /kv/K` outside a transaction is not part of any check.
- **A rolling upgrade can't break it.** Ranged commits wait until every replica of the group has said, in its Raft replies, that it understands them; until then they are refused before the log and aborted at apply. A ranged commit sent to an older server gets 404, not a commit without its ranges.

| Same 30 random histories (9000 steps, 1171 transactions with writes, 810 read-only) | Committed | Aborted | Abort rate of writers | Cycles |
|---|---|---|---|---|
| snapshot isolation | 890 | 281 (`write_conflict`) | 24 % | 30 of 30 histories |
| M8 serializable (point reads only) | 817 | 354 (268 write, 86 read) | 30 % | 29 of 30 |
| M9c serializable | 719 | 452 (234 write, 77 read, 141 range) | 39 % | **0** |

That is the price of the real guarantee on a deliberately tiny, hot key space: 15 percentage points more aborts than snapshot isolation.

On the kind cluster, from `make down` (27 s) + `make up` (4 min 16 s, two groups + controller), the whole e2e suite passed (13 of 13, 413 s):

| Test | Result |
|---|---|
| `TestE2EPhantomDependsOnIsolation` (through `127.0.0.1:8080`) | snapshot isolation: both bookings commit, 2 bookings; serializable: bob aborted `read_range_conflict`, 1 booking. The CLI demo above is from the same cluster afterwards, and Prometheus then showed `yad_txn_aborts_total{reason="read_range_conflict"}` = 2 and 4 range checks (counted on every replica) |
| Every M4–M9b e2e test | chaos: 7846 operations, checker `ok`, 3 leader kills (one the controller's); reads under chaos: 5884 operations `ok`, every data pod served follower reads; wiped node restored from S3 at index 7277, caught up in 7 s; add-group (2 → 3) 8172 operations `ok`, settled in 30 s; bank 752 commits, 445 audits, total 800; change feed under a leader kill and two moves: consumers caught up, 2108 events applied |

---

## What a phantom is

Like I'm five: you look in the box of crayons for a red one, there is none, so you go and buy one. Your sister looked at the same moment, saw no red one either, and bought one too. Neither of you touched a crayon the other one touched. The problem is a crayon that **wasn't there** when you looked.

DDIA ch 7 calls it a **phantom**: a write in one transaction changes the result of a search query in another. Write skew (M8's doctors) came from two transactions reading the *same* keys and writing different ones; M8 caught it by remembering the keys a transaction read and checking them at commit. A search reads keys that don't exist yet, so there is nothing to remember. The rule "one booking per room and hour" lives in a *range* of keys, `{rooms}room-1/12:00/…`, and a new booking is a new key inside it.

DDIA lists the ways out: materialise the conflict (a key per room and hour that every booking writes), take **index-range locks** (lock the range you searched, 2PL), or let serializable snapshot isolation detect it. YAD does the optimistic version of the range lock: it remembers the ranges a transaction scanned, and at commit checks whether anything was written into them since the snapshot.

## Scans inside a transaction

A scan is the M8 snapshot read for a range: no log entry, any replica that has applied the snapshot gives the same answer (M9b `read=follower` works too). Keys are stored as `shard | key | ^timestamp`, newest version first, so a range of user keys is a range of storage keys, and the visible value of each key is the first version at or below the snapshot. `changes-snapshot` (M9a) already walked a shard that way; M9c moved its loop into `visibleRange` and both use it:

```go
func (server *Server) snapshotScan(command Command) (SnapshotPage, error) {
	keyRange := KeyRange{Start: command.Key, End: command.End}
	if !keyRange.valid() {
		return SnapshotPage{}, ErrBadRange                  // 400: not inside one {tag}
	}
	shard := command.Shard
	if shardctrl.ShardOf(keyRange.Start) != shard {
		return SnapshotPage{}, ErrCrossShard                // 400: the range is in another shard
	}
	...                                                     // limit at most 1000, serves(shard), snapshot not ahead / not too old
	return server.visibleRange(shard, command.Snapshot,
		storageKey(shard, keyRange.Start, latestPosition),  // the newest version of Start sorts first
		storageKey(shard, keyRange.End, latestPosition), limit) // stop before any version of End
}
```

### A range must stay in one shard

Keys are hash-partitioned: `room-1/12:00/alice` and `room-1/12:00/bob` land in unrelated shards, and the key range between them covers all 12. A scan answered by one shard would silently miss the rest. So a range must start with a complete `{tag}` and end no later than the end of that tag:

```go
func (keyRange KeyRange) valid() bool {
	tag := leadingTag(keyRange.Start)                        // "{rooms}" from "{rooms}room-1/12:00/"
	if tag == nil || bytes.Compare(keyRange.Start, keyRange.End) >= 0 {
		return false                                         // no tag at the very start, or an empty range
	}
	return bytes.Compare(keyRange.End, prefixEnd(tag)) <= 0  // prefixEnd("{rooms}") = "{rooms~": nothing past the tag
}
```

Every key between `"{rooms}…"` and `"{rooms~"` starts with `{rooms}`, so its tag is `rooms` and its shard is `ShardOf(Start)`. The tag has to be at position 0: `hashTag` uses the first `{` anywhere in the key, and a range of keys like `x{rooms}…` would mix in `x{other}…`.

### The client remembers what it covered

The server answers a page of at most 1000 keys and says `"more": true` if the range goes on. The client has two jobs: give the caller a result whose length means something, and remember exactly which part of the range it saw. Remembering the whole range after reading one page would abort on writes the transaction never looked at; remembering nothing would miss phantoms.

```go
from := keyRange.Start
for {
	page, err := txn.scanPage(from, keyRange.End, limit)       // one GET /txn/scan, at most pageSize keys
	...
	for _, pair := range page {
		stored[string(pair.Key)] = string(pair.Value)
		from = append(bytes.Clone(pair.Key), 0x00)             // "key\x00" is the next possible key after "key"
	}
	if len(page) < txn.pageSize(limit) {
		break                                                  // the server had no more: covered is the whole range
	}
	covered.End = from                                         // seen so far: [Start, last key + \x00)
	if limit > 0 && len(txn.withOwnWrites(stored, covered)) >= limit {
		break                                                  // enough keys, counting my own puts and deletes
	}
	covered.End = bytes.Clone(keyRange.End)                    // keep reading pages
}
visible := txn.withOwnWrites(stored, covered)                  // my buffered puts appear, my deletes vanish
keys := slices.Sorted(maps.Keys(visible))
if limit > 0 && len(keys) > limit {
	keys = keys[:limit]                                        // own inserts pushed it over: cut, and cover less
	covered.End = append([]byte(keys[limit-1]), 0x00)
}
txn.ranges = append(txn.ranges, covered)                       // sent with the commit if serializable
```

So `ScanPrefix(prefix, 0)` returns **every** key, page by page, and `ScanPrefix(prefix, 10)` returns 10 keys unless the range has fewer: the loop keeps reading past keys the transaction deleted itself. My first version returned one page and set the covered range right, but a caller asking for "all bookings" couldn't tell "these are all" from "these are the first 1000" (the review of my own work caught it before the e2e run).

The ranges travel in the commit body as base64 (`"ranges":[{"start":"e3Jvb21z…","end":"…"}]`), because the end of a prefix is not always text: the prefix end of `a\xff` is `b`, of `é` (bytes `c3 a9`) it is `c3 aa`, half a character.

## The commit check: backward validation

Like I'm five: before you hand in your homework, the teacher looks at the list of everything that changed on the board since you took your photo. If anything on that list is something you looked at, or is inside a part of the board you looked at, you start again.

In DDIA's words this is **optimistic concurrency control** with **backward validation**: let the transaction run without locks, and at commit compare it with the transactions that committed in the meantime. YAD already had all the pieces: the commit is one log entry, applied on every replica at one point of the log, with every earlier commit known. M9c adds one more check to `commitConflict`:

```go
if command.Isolation == IsolationSerializable {
	for _, key := range command.Reads {                     // M8: a key it read got a newer version
		if changed, err := server.changedSince(command.Shard, key, command.Snapshot); changed || err != nil {
			return AbortReadConflict, err
		}
	}
	if !server.options.skipRangeValidation {                // the negative control switches only this off
		return server.rangeConflict(command.Shard, command.Snapshot, command.ReadRanges)
	}
}
```

### Why the change feed

"Was anything written into `[start, end)` after my snapshot?" has two possible answers in YAD's storage:

| Where to look | Cost of one check | Why |
|---|---|---|
| The versions in the range: any version with a timestamp above the snapshot | every version of every key in the range, back 30 s | a range is also *old* versions: an audit scanning 8 bank accounts walks hundreds of versions |
| **The shard's change feed (M9a) from snapshot + 1 to the clock** | one small event per commit made **during** the transaction | **chosen**: the cost is the concurrency, not the size of the data |

The feed is exactly a list of "commit `ts`: these keys". M9a keeps it for at least two minutes and never trims past the watermark, and a commit whose snapshot is below the watermark is refused before any of this (`snapshot_too_old`). So for every commit that gets here, every event between its snapshot and the clock is still there:

```go
func (server *Server) rangeConflict(shard int, snapshot uint64, ranges []KeyRange) (string, error) {
	clock := server.state.Txn[shard].Clock                  // the APPLIED clock, never "the end of the feed on disk"
	if len(ranges) == 0 || snapshot >= clock {
		return "", nil                                      // nothing committed since the snapshot
	}
	if clock-snapshot > maxRangeCheckEvents {
		return AbortValidationTooLong, nil                  // more than 4096 commits since: bounded work per log entry
	}
	server.rangeChecks.Add(1)
	pairs, err := scanLimit(server.store, feedKey(shard, snapshot+1), feedKey(shard, clock+1), int(clock-snapshot))
	...
	if uint64(len(pairs)) != clock-snapshot {
		return "", errFeedHole                              // fail closed: a missing event is an error, never "no conflict"
	}
	for index, pair := range pairs {
		if _, timestamp, err := parseFeedKey(pair.Key); err != nil || timestamp != snapshot+1+uint64(index) {
			return "", errFeedHole                          // the events must be exactly snapshot+1, snapshot+2, ...
		}
		event, err := decodeEvent(pair.Value)
		...
		for _, write := range event.Writes {                // a put or a delete: a delete inside a range changes it too
			for _, keyRange := range ranges {
				if keyRange.contains(write.Key) {
					return AbortReadRangeConflict, nil
				}
			}
		}
	}
	return "", nil
}
```

Three details that matter:

- **The applied clock, not the end of the feed.** A pod restarted before its first Raft snapshot replays the log over an LSM store that already holds later events (the M8 review found the same trap for versions). Reading "to the end of the feed" would see the future and abort a commit that committed the first time. `TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes` now has two ranged commits; with the scan running to the end of the feed it fails at entry 3.
- **Fail closed.** The feed is dense (one event per timestamp), so a short scan means something is wrong. A hole returns an error: the commit is not applied, and the client gets a 500 instead of a wrong `committed`. The shard-move test with the moved feed dropped (`dropMovedFeed`) ends exactly there.
- **Bounded.** The apply loop holds the state lock; M8's review taught me not to do unbounded work there. 4096 events is about 3.5 minutes of the e2e bank workload (752 commits in 40 s). A transaction can live 30 s anyway (`snapshot_too_old` after that), so `validation_too_long` only fires on a shard doing more than about 136 commits a second for the whole life of the transaction.

### Why this is serializable

Every check (written keys, read keys, read ranges) asks the same question: "did anything I depended on change between my snapshot and my commit?" If not, the transaction would have read exactly the same things had it run, alone and instantly, at its commit position. So **every committed transaction behaves as if it ran at its commit point, and the commit order is a serial order.** That is the whole proof, and the checker below tests it.

## Why not SSI

DDIA's **serializable snapshot isolation** (Cahill, Fekete; PostgreSQL's `SERIALIZABLE`) is smarter. It tracks rw-antidependencies ("T1 read something that T2 later overwrote") and aborts only when a transaction has one coming in **and** one going out (a "dangerous structure"), because every cycle needs such a pivot. My check aborts on any single incoming overwrite, even when no cycle could form.

| | Backward validation (chosen) | SSI |
|---|---|---|
| What the server must remember | nothing new: versions and the feed are already there | the read sets (SIREAD locks) of every transaction that might still commit, including the open ones |
| Where it would live in YAD | | new replicated per-shard state, moved with shards, in Raft snapshots and S3 (a format change), vacuumed by the watermark |
| Read-only transactions | commit locally, never talk to the server | must register their reads, or be proven safe ("safe snapshots") |
| Aborts | more: one overwritten read is enough | fewer: only pivots |

M8 decided that the server keeps **no** state about open transactions (that is why a leader change or a shard move in the middle of one costs nothing). SSI would undo that. The price is visible in the table at the top: on a tiny, hot key space, 39 % of writing transactions aborted against 24 % under snapshot isolation. I didn't build SSI as a second mode, so I can't give its number on the same histories; it would land somewhere between.

## The read-only anomaly, and why read-only transactions still commit locally

Like I'm five: the shop closes today's till and opens a new one. The report for today's till says "3 receipts". Then a slow cashier, who started before the till was closed, adds a 4th receipt to *today's* till. The report was printed and was wrong, although it only read.

Fekete, O'Neil and O'Neil found that under snapshot isolation a transaction that only **reads** can see a state that no serial order produces. The three transactions in `TestReadOnlyAnomaly`:

1. **receipt** begins and reads "current batch = 1".
2. **close** reads batch 1, writes batch = 2, commits.
3. **report** begins after that, reads batch = 2, so it scans the receipts of batch 1: none. Read-only.
4. **receipt** commits its receipt into batch 1.

Under snapshot isolation all of it commits, and the report showed a closed batch 1 with 0 receipts, while afterwards batch 1 has one. The checker finds the cycle: receipt → close (receipt read the batch close overwrote), close → report (report read close's batch), report → receipt (report's scan missed receipt's new key).

M8 ruling 12 lets a read-only transaction "commit" without telling the server. Is that still right? Yes, **because** every writer is validated: receipt read "batch" and close overwrote it after receipt's snapshot, so receipt aborts with `read_conflict`. With all writers serializable, the state at any snapshot S is exactly the serial state after commit S, so a read-only transaction is placed at S in the serial order and needs no check. The test shows the anomaly under snapshot isolation and the receipt aborting under serializable. (It is a point read that catches it here, so M8's check already did; the point of the test is that the read-only side needs nothing.)

## Mixed isolation levels

M8 said: the guarantee holds only if every transaction that writes those keys is serializable. M9c narrows that and gives a switch:

- With mixed levels, each **serializable** transaction is still atomic at its commit point (its checks don't depend on how others committed). What breaks is the snapshot-isolation writers: they can commit on stale reads, and a history with them in it may have no serial order.
- `--min-isolation serializable` (chart `minIsolation`) refuses a snapshot-isolation commit in `Server.Execute`, with 400, **before** it is proposed. A check at apply would depend on a flag that may differ between replicas during a roll and make them diverge; before the log, a mismatched flag can't make replicas diverge. The flag that counts is the **leader's**: a follower forwards the request and the leader runs `Execute` again. So while the leader still has the old flag, **every** snapshot-isolation commit gets through, not just one.
- Plain `PUT` and `DELETE` stay allowed: a single blind write has no reads, so it is serializable at its place in the log.
- The default stays `snapshot`, so the snapshot-isolation demos and the M8 bank e2e test keep working. `TestSerializableBankAndBookingsUnderFaults` runs with the flag on.

## Rolling upgrades: the protocol level

`make up` over a running cluster replaces the pods one at a time and keeps their disks, so each group runs old and new binaries side by side for minutes. A commit with ranges is a new kind of Raft command, and an M9b binary gets it wrong in two ways:

- **(a) An old replica applies it.** Gob drops the field it doesn't know, `ReadRanges`. The old replica checks only keys and commits; the new replicas check the ranges and abort. The replicas now hold different data.
- **(b) An old pod decodes the request.** If the old pod is the leader, or a follower forwards the raw body to it, its JSON decoder drops `"ranges"` before anything reaches the log. Every replica then agrees, on a commit that let the phantom in.

A storage format bump (refuse the old disk, `make down && make up`) would stop the roll, but it only fires on a disk that has a Raft snapshot, and it forbids the rolling upgrade instead of making it safe. YAD uses a **protocol level** instead:

| Step | Where |
|---|---|
| Every AppendEntries reply carries `Protocol`, the level of the follower's build (1 for M9c). An M9b reply has no such field, so it decodes as 0 | `raft.HandleAppendEntries` |
| The leader remembers each peer's level for the current term, and forgets them all when a new term starts | `handleAppendEntriesReply`, `becomeLeader` |
| A loop on the leader proposes `raise-protocol` once every other peer has answered this term with level 1 | `runProtocolGate` |
| Applying it sets `groupState.Protocol`, which is replicated and in the Raft snapshot | `applyCommand` |
| Before the log: a ranged commit is refused with 503 (`ErrRangesNotEnabled`) while the level is 0; clients retry | `Server.Execute` |
| At apply: a ranged commit that got into the log anyway aborts with `ranges_not_enabled`, on every new replica the same way | `commitConflict` |

That closes (a): an old replica is never asked to apply a ranged commit, because the level is raised only after every replica has said it is new. For (b) the check can't live on the server, because the old server is the one that drops the field. So the **client** sends ranged commits to a new route, `POST /txn/commit-ranged`; an M9b server has no such route and answers 404, and `RemoteTxn` turns that into `ErrRangesNotSupported`: nothing committed. A forwarding follower keeps the path, so a new follower in front of an old leader gets the same 404.

On the kind cluster, a rolling `make up` from the M9c build to this one (3 groups, disks kept) took 46 s; `/status` answered without a `protocol` field from the old pods, then `"protocol":0` once from a new one, then `"protocol":1` from every group about 2 s later. The whole e2e suite afterwards: 13/13 in 420 s (chaos 7130 operations, reads under chaos 7053, S3 restore at index 15216 caught up in 7 s, add-group 7646 operations settled in 21 s, bank 728 commits and 428 audits at 800, change feed and phantom demo OK).

The cost: the level only goes up. An M9b binary that rejoins a raised group would apply ranged commits without the ranges again.

## Checking serializability: the serialization graph

Like I'm five: draw an arrow from every kid who must have gone first to every kid who must have gone after. If the arrows go round in a circle, there was no order in which they could have taken turns.

Adya's **direct serialization graph** has one node per committed transaction (read-only ones too) and an arrow for each "must come before":

| Arrow | Meaning |
|---|---|
| `ww` | T2 overwrote the version T1 wrote |
| `wr` | T2 read a value T1 wrote |
| `rw` | T1 read a version that T2 later replaced, so T1 must come before T2 (an anti-dependency) |
| `rw-scan` | T1's scan of a range did not see a key T2 later wrote into it: the predicate version of `rw` |

A cycle means no serial order exists. The checker doesn't trust YAD's own story: each transaction writes its own ID as the value, so "which version did this read see" comes from the value it read, not from the snapshot number. Only the order of versions of one key comes from the commit timestamps.

```go
func (graph *graph) read(reader Txn, key, saw, kind string) error {
	if saw == reader.ID {
		return nil                                            // its own write: no arrow
	}
	versions := graph.versions[key]                           // [initial, t3, d7 (a tombstone), ...] in commit order
	if len(versions) == 0 {
		versions = []version{{deleted: true}}                 // the initial version: "does not exist"
	}
	position := slices.IndexFunc(versions, func(candidate version) bool { return candidate.writer == saw })
	if saw == "" && reader.Snapshot > 0 {                     // found absent: the newest version at or below the snapshot
		position = 0
		for index, candidate := range versions {
			if candidate.ts <= reader.Snapshot {
				position = index
			}
		}
		if !versions[position].deleted {
			return fmt.Errorf("serialcheck: %s found %s absent at %d, but %s's value was visible", ...)
		}
	}
	switch {
	case position < 0:
		return fmt.Errorf("serialcheck: %s read %s written by %s, which did not commit", ...) // a dirty or aborted read
	case saw != "" && versions[position].deleted:
		return fmt.Errorf("serialcheck: %s read a value of %s from %s, which deleted it", ...)
	}
	graph.add(versions[position].writer, reader.ID, ReadDependency, key) // the writer came first
	if position+1 < len(versions) {
		graph.add(reader.ID, versions[position+1].writer, kind, key)     // whoever replaced what I saw came after me
	}
	return nil
}
```

A scan is a read of **every** key in its range, including keys it did not return (those it read as "did not exist yet"). That is what makes a phantom an arrow: bob's scan read "12:00/alice does not exist", alice wrote it, so bob → alice; and alice → bob the same way.

Deletes (added in the fix pass) are versions too: a **tombstone** with the deleter's ID and commit timestamp. A key a transaction found absent then has more than one candidate, the initial version or any tombstone, and the value can't say which. So each transaction records its snapshot, and an absent read means "the newest version at or below my snapshot", which must be a tombstone (or the initial version); if that version holds a value, the history is wrong and the checker says so.

There are two drivers. The first (`history_test.go`) runs on one server without the network, so it is deterministic: a seeded random number generator opens up to 4 transactions at once and interleaves their point reads, scans and writes over 6 keys, 300 steps per seed, 30 seeds, in about 20 ms. The checker's own tests are hand-built histories: write skew, the phantom and the read-only anomaly are cycles; a serial history with own writes and read-only transactions is not; a read of an aborted write is an error.

The second (`history_http_test.go`, fix pass) goes through what a real client uses: `RemoteTxn` over HTTP against a 3-node cluster, with pages of 2 keys, random scan limits (0 to 3), deletes inside transactions, and plain `PUT`/`DELETE` outside them (one step in 8). Plain writes are not recorded by the driver; after the run it reads the change feed and adds each non-transaction event as a one-write transaction at its timestamp (a plain put's value is unique, a plain delete is named `d<ts>`). In `-short` (CI) it runs 3 seeds of 120 steps, about 4 s, and must find no cycle. Its negative control is a client that sends nothing for a scan its limit cut short: at 120 steps it found no cycle in 3 seeds, so it runs 10 seeds of 300 steps (about 30 s, only without `-short`) and finds cycles at seeds 5 and 9, both two `rw-scan` arrows. The same 10 × 300 with the real client: 0 cycles.

## The tests

| Test | What it proves |
|---|---|
| `TestRangeMustStayInsideOneTag`, `TestPrefixRangeEnd` | no tag, a tag not at the start, `{}`, an end past the tag, an empty range: refused; `a\xff` ends at `b` |
| `TestInsertIntoAReadRangeAborts`, `TestDeleteInsideAReadRangeAborts`, `TestWritesOutsideTheRangeCommit` | inserts and deletes inside a scanned range abort; writes just before, just after and in another shard don't |
| `TestSnapshotIsolationIgnoresRanges`, `TestSkipRangeValidationLetsThePhantomIn` | the phantom commits under snapshot isolation and under M8's point-only check |
| `TestRangeValidationFailsClosedOnAFeedHole`, `TestValidationTooLong` | a missing feed event is an error; more than 4096 events is `validation_too_long`; a commit without ranges is unaffected |
| `TestReplayOverAStoreThatIsAheadGivesTheSameOutcomes` (extended) | ranged commits replayed over a store that already holds later events give the same answers |
| `TestRangedCommitAfterTrimAndVacuum` | after the feed is trimmed and versions vacuumed up to the watermark: below it `snapshot_too_old`, at it the range check still works |
| `TestRangedTransactionSpansAShardMove`, `TestRangedCommitFailsClosedWithoutTheMovedFeed` | scan at the old owner, an insert, a move, commit at the new owner: `read_range_conflict`; with the moved feed dropped the commit is refused, not committed |
| `TestSnapshotScanSeesTheSnapshot`, `TestScanRequestParsing` | later puts, deletes and inserts are invisible; limit and `more`; a shard outside 0..11 is a 400 (it would have indexed the routing table) |
| `TestScanSeesItsOwnWrites`, `TestTruncatedScanCoversOnlyWhatItReturned`, `TestScanWithoutALimitReadsEveryPage`, `TestScanFillsItsLimitPastOwnDeletes`, `TestScanStopsWhenAFullPageEndsAtTheRangeEnd`, `TestScanThroughAFollower` | the client side, over HTTP on a 3-node cluster (pages of 2 keys in the paging test) |
| `TestMinIsolationRefusesSnapshotCommits`, `TestRangeCheckMetrics` | the flag, through a follower and in-process; the new counters |
| `TestPhantomDependsOnIsolation` | the booking demo over HTTP: 2 bookings under SI, 2 with point checks only, 1 under serializable |
| `TestReadOnlyAnomaly` | Fekete's batch and receipts |
| `TestRandomHistoriesAreSerializable`, `TestCheckerFindsCyclesWithoutValidation` | the table at the top; the negative controls must find cycles, and with only ranges off every cycle has a scan edge |
| `TestSerializableBankAndBookingsUnderFaults` | below |
| `TestBookingsCatchPhantomsUnderSnapshotIsolation` | the booking invariant is not vacuous: under snapshot isolation the audits find double bookings |
| `TestE2EPhantomDependsOnIsolation` | the demo against the kind cluster through `127.0.0.1:8080`; first waits until `/status` reports protocol 1 |
| `TestLeaderKnowsWhenEveryPeerSpeaksAProtocolLevel`, `TestEveryAppendEntriesReplyCarriesTheProtocolLevel` (raft) | a peer replying 0 holds the level back; a new term starts over; rejected and accepted replies both carry the level |
| `TestRangedCommitAbortsAtApplyUntilTheProtocolIsRaised`, `TestRangedCommitIsRefusedBeforeTheLogUntilEveryReplicaHasTheProtocol`, `TestProtocolIsRaisedOnceEveryPeerSpeaksIt` | before the raise: 503 before the log, `ranges_not_enabled` and an unchanged clock on all 3 replicas; a healthy cluster raises it within 3 s |
| `TestRangedCommitsUseTheirOwnRoute`, `TestAnOlderServerCannotDropTheRanges` | only a commit with ranges uses `/txn/commit-ranged`; a server without it means `ErrRangesNotSupported` and nothing committed |
| `TestScanFollowsMoreWhenTheServerPageIsSmaller` | a server with pages of 2 under a client asking for 1000: the client follows `more`, not the page length |
| `TestOversizedCommitsAreRefusedBeforeTheLogAndAtApply`, `TestOversizedCommitIsA400` | more than 256 ranges, 4096 reads or 4096 writes: 400 before the log, refused at apply too |
| `TestClientHistoriesAreSerializable`, `TestClientHistoryCatchesAClientThatDropsCutRanges` | the HTTP history driver above and its negative control |
| `TestAbsentReadsResolveToTheTombstoneAtTheSnapshot`, `TestPhantomThroughADeleteIsACycle` (serialcheck) | deletes as tombstones |

**The bank, serializable, with bookings.** The M8 bank workload got a fourth kind of client: a **booker** picks one of 4 slots, scans it, books it if it is empty and cancels the booking if it isn't. The auditors scan all bookings at their snapshot and check every slot has at most one. It runs with `--min-isolation serializable` on the M3 unreliable transport, with the nemesis crashing and partitioning replicas, the bank shard's leader crashed every 0.7 s, and the shard moved between groups twice. One run: 158 commits, 63 `write_conflict` and 5 `read_range_conflict` aborts, 26 unknown outcomes, 26 bookings and 26 cancellations, 142 audits all at 800 and never a double booking, 19 leader kills, 2 moves. The same bookers under snapshot isolation on a healthy cluster double-book within 3 s (204 audits saw it). No commit or audit counts are asserted: those floors were what made earlier tests flaky.

`go test -race -short ./...`: 35 new tests. The kvraft package takes 177 s on CI under `-race` (157 s before M9c). Timed alone under `-race -short`, the new tests that start clusters take about 18 s (the serializable fault run 10.6 s, the SI bookings control 3.3 s, the two move tests 2.7 s, the phantom demo 0.9 s); the 300 s limit is still some way off, but it is the package to watch. After the fix pass (protocol gate, the HTTP history driver, caps) it is 186 s on CI.

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| A scan with `shard=99` would have crashed the router | A scan has no key, so the router takes the shard from the request; a snapshot get takes it from the key | The scan request refuses a shard outside 0..11 (400) before routing; `TestScanRequestParsing` |
| Design trap: a free `[start, end)` range | Hash partitioning scatters a key range over all shards; a one-shard answer would be silently incomplete, and `checkSingleShard` would have nothing to check | A range must stay inside one leading `{tag}` |
| Design trap: validating to the end of the stored feed | Replay over a store that is ahead (M8 review) sees future events | Read up to the applied clock; the negative run of the replay test fails at entry 3 |
| `TestReadOnlyAnomaly` and `TestRangedCommitAfterTrimAndVacuum` passed on the first run | Both behaviours came from earlier work: M8's point check catches Fekete's example, and the watermark already keeps the feed | Kept as tests of what the new design relies on; each has a reason in its own section |
| Extending the shared `Txn` interface (`ScanPrefix`, `Delete`) | Adaptors live in `cmd/yad`, `internal/kvraft` tests and `deploy/e2e`, which CI compiles only without the `e2e` tag | `go vet -tags e2e ./deploy/e2e` locally |
| A scan whose full page ended exactly at the range end failed with 400 | The next page would have started at `last key + \x00`, which equalled the end: an empty range, refused | Stop paging when the next start reaches the end; `TestScanStopsWhenAFullPageEndsAtTheRangeEnd` |
| A scan with a limit returned one page | The covered range was right, so commits were safe, but "0 means everything" quietly meant 1000, and a page thinned out by the transaction's own deletes looked complete | `Scan` pages until it has `limit` keys or the range ends; limit 0 reads every page |
| (review) A rolling `make up` would have let replicas diverge on a ranged commit, or an old pod commit it without its ranges | Gob and JSON both drop unknown fields silently; the plan's ruling 6 said "no format change" and stopped there | A replicated protocol level, and `/txn/commit-ranged` for the old-pod case: section "Rolling upgrades" |
| (review) A server with smaller pages than the client made a scan look complete | The client stopped when a page was shorter than the page size it asked for | Loop on the server's `more` flag; `TestScanFollowsMoreWhenTheServerPageIsSmaller` |
| (review) A commit could carry any number of ranges, each scanned against up to 4096 events at apply | No cap | At most 256 ranges, 4096 reads and 4096 writes, checked before the log and at apply |
| (review) The random histories never went through `RemoteTxn`, plain writes or deletes | The first driver called the server directly, to stay deterministic | A second driver over HTTP; the checker learned tombstones |
| The HTTP negative control found nothing at first | 3 seeds × 120 steps rarely produce two cut scans that miss each other's writes | 10 × 300 without `-short`; finds 2 cycles |
| Plan said "M8's point-only check fails" for the demo | M8's mode no longer exists as a level | A test-only server option `skipRangeValidation` is the M8 behaviour, used by the demo test, the checker's negative control and nothing else |

---

## Limits (on purpose), and what's next

- **Backward validation, not SSI.** It aborts whenever something a transaction read changed, even with no cycle possible. On hot ranges that costs commits (table at the top).
- **Ranges live inside one `{tag}`**, because transactions are single-shard. A scan over a key range across shards needs cross-shard transactions.
- **A long serializable transaction on a busy shard aborts** with `validation_too_long` after 4096 commits since its snapshot (and with `snapshot_too_old` after 30 s, as before).
- **`--min-isolation` is a per-node flag**, checked before the log on the leader. During a rolling change of the flag, every snapshot-isolation commit gets through while the leader still has the old value.
- **Serializable only covers what the client reports.** `RemoteTxn` reports every key it read and every range it scanned. A client that reads with `GET /kv/K` outside the transaction, or a hand-written client that leaves reads out of the commit, gets no check for them.
- **The protocol level can't go down.** Once a group has raised it, an M9b binary must not rejoin that group: it would ignore the ranges of a ranged commit and diverge. Downgrade with `make down && make up`.
- **Ranged commits need every replica up.** The leader raises the level only after every peer has answered in the current term; with one replica down from the start of a term, ranged commits get 503 until it is back.
- **The checker needs unique values**, which is why it runs on its own workloads, not on the bank.
- **Next:** transactions across shards (a timestamp oracle or hybrid clocks, and two-phase commit).

---

## Glossary

| Word | Meaning |
|---|---|
| Phantom | A write that changes the result of another transaction's search (scan), typically a new key in the scanned range |
| Scan / range read | Reading every key in `[start, end)` at the snapshot |
| Covered range | The part of a range a scan actually saw: all of it, or up to its last key if the limit cut it short |
| Backward validation | At commit, compare the transaction with those that committed since it started; abort if it depended on something they changed |
| SSI | Serializable snapshot isolation: track who read what someone later overwrote, abort only at "dangerous structures" |
| Anti-dependency (rw) | T1 read a version that T2 replaced: T1 must come before T2 |
| Serialization graph | Transactions as nodes, "must come before" as arrows; a cycle means not serializable |
| Read-only anomaly | Under snapshot isolation, a read-only transaction sees a state no serial order produces |
| `--min-isolation` | The weakest isolation a commit may ask for on this cluster |
