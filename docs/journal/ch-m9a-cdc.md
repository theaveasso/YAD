# M9a — A change stream out of the database

*Milestone: M9a · Date: 2026-12-11 · DDIA ch 11 (stream processing: change data capture, log-based message brokers, consumer offsets)*

## The result

- **Every committed write is an event.** A plain put or delete is one event; a whole transaction is **one** event holding all its writes. Each event has a **position** in its shard's feed: 1, 2, 3, … with no gaps.
- **A consumer reads after a position**, keeps the position of the last event it applied, and after a disconnect asks again from there: it gets every event exactly once, in order. If it was away so long that the feed no longer holds its position, it gets a clear **410 "resync"** and rebuilds from a consistent snapshot at position T, then follows the feed after T.
- **The feed survives what the cluster survives**: leader kills, pod restarts, Raft snapshots and log compaction, S3 restores, and a shard moving to another group in the middle of the stream.
- **A derived view from the stream.** The demo keeps a count of orders per status, built only from the events, and checks it against a fresh snapshot of the database:

```text
$ go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo cdc
consumer: snapshot of shard 9 at position 373 (0 orders), then following the feed
  shard  9 @ 374  txn put {shop-m048}order-0 = "new"
  shard  9 @ 375  txn put {shop-m048}order-1 = "new"
  shard  9 @ 376  txn put {shop-m048}order-2 = "new"
  shard  9 @ 377  txn put {shop-m048}order-3 = "new"
  view at @ 383:  new 10
  view at @ 393:  new 7  paid 2  shipped 3
  view at @ 403:  new 3  paid 1  shipped 7
  view at @ 413:  new 1  paid 3  shipped 7
writer: 45 committed changes to {shop-m048}order-* (transactions: new -> paid -> shipped, some cancelled)
derived view, from the stream:  new 1  paid 2  shipped 8  (position 418)
recount from a snapshot at 418:  new 1  paid 2  shipped 8  -> match
```

![A consumer builds a count of orders per status from the change stream](../images/cdc-orders.svg)

On the kind cluster, from `make down` (37 s) + `make up` (5 min 36 s, two groups + controller), the whole e2e suite passed (9 of 9, 416 s). After the review fixes (base64 for binary keys, the slow consumer's drain) a rolling `make up` put the final server code on that cluster and the whole suite ran again: 8 of 9 passed, and the new test failed before doing anything because it read the shard config while the controller pods were still restarting (fixed: it waits for a config with two groups); run alone again, it passed:

After the second review's fix pass (resync holds, moves that carry only the events above the watermark, samplers on every replica), a rolling `make up` (62 s) put that code on the same cluster, and the whole suite passed again, 9 of 9 in 416 s: the change-feed test had 1052 acknowledged writes on shard 10, a leader killed at +10 s, a move at +20 s with the slow consumer at 1217 against a clock of about 1222, both consumers caught up at 1788 with 1006 and 1005 events applied, at most 2090 events sent per minute, slow-consumer lag up to 4; chaos 3407 operations ok; S3 restore at index 10965; add-group 4 → 5 groups ok; bank transfers 383 commits, 207 audits, total 800. The largest shard install the data pods logged on this cluster was 1731 stored pairs, in 6–11 ms.

| Test | Result |
|---|---|
| `TestE2EChangeFeedSurvivesLeaderKillAndMove`: 3 writers (puts, deletes, two-key transactions) on a `{cdc-…}` shard through `127.0.0.1:8080` for 45 s; a live consumer and a slow one (30 ms per event while the writers run), both started from a snapshot; the owner's leader pod deleted at +10 s, the shard moved to another group at +20 s and back at +32 s | from-zero run: shard 8 on group 1, 2022 acknowledged writes, leader `yad-g1-0` deleted (term 1 → 2); both consumers caught up at **1939** and applied **1939 events each, every one "previous + 1"**, both views equal to a snapshot at 1939 and to plain `GET`s; Prometheus: up to 4118 events sent per minute, slow consumer lag up to 364. Final code: shard 6 on group 1, 1071 acknowledged writes, `yad-g1-1` deleted (term 11 → 12), slow consumer at 965 with the shard clock at about 968 when it moved; both consumers (started from a snapshot at 528) applied 1030 events each and ended equal to the database at 1558 |
| Every M4–M8 e2e test, now with the feed in every snapshot and shard move (final code) | chaos: 2823 operations, checker `ok`; wiped node restored from S3 at index 6965, caught up in 7 s; add-group (3 → 4 groups): 3649 operations, checker `ok`, settled 32 s after `make add-group`; bank: 399 commits, 216 audits all 800 |

- In-process, on the M3 unreliable transport, with replicas crashed and partitioned, the `{cdc}` shard's **leader** crashed every 0.7 s and the shard **moved between groups twice**: 192 acknowledged writes, 154 events in the `{cdc}` shard, 6 leader kills, 2 moves, 17 nemesis events (four `-race` runs: 56–154 events, 6–8 kills, 0 problems). Every consumer (one live, one deliberately slow, one that started from position 0 after everything) ended with exactly the database's keys at its position, and every event it got was "previous + 1". With the feed dropped on a shard move (a test-only bug), the same test fails: `the change feed is missing an event it should hold`.
- `go test -race -short ./...`: 30 new tests (plus 1 e2e); the kvraft package takes 123 s under `-race` (was 88 s).

---

## Change data capture

Like I'm five: the database is a shop. CDC is a receipt printer bolted to the till: every time the till rings something up, a receipt comes out, numbered. Anyone who wants to keep their own copy of the shop's books (a search index, a cache, a report) just reads the receipts in order. If they go for lunch, they come back and continue from the last receipt number they kept.

DDIA ch 11 calls this **change data capture**: make the database's own record of writes available as a stream, so other systems ("derived data") can follow it instead of the application writing to all of them (and getting them out of sync when one write fails). Real databases do it by reading their replication log (PostgreSQL logical decoding, MySQL binlog, MongoDB change streams); Debezium turns those into Kafka topics.

## The position is the commit timestamp

Like I'm five: the receipts are already numbered, because M8 gave every shelf its own ticket roll.

M8 gave each shard a **clock**: every write applied to the shard takes `clock + 1`, and a transaction's writes share one number. That clock has exactly the three properties a feed position needs:

| Property | Why the M8 clock has it |
|---|---|
| dense (no gaps) | only `writeVersions` moves it, always by exactly 1, and only when something is written |
| the same on every replica | it changes only when a log entry is applied |
| survives a move | the clock travels with the shard (M8's hard lesson) |

The Raft log index does not work: a log also holds reconfigurations, watermarks and gets, two groups' indexes mean nothing to each other, and a shard that moves starts a new log on the new group.

So "gap-free" is a simple check: **the next event must be position + 1**.

## One more key per write

Like I'm five: next to the shelf, the shop keeps a second notebook where each line is "receipt 17: put X". The notebook is written in the same pen stroke as the shelf, so they can't disagree.

The versions are sorted by key, then newest first, which is perfect for reads ("what was `x` at time 12?") and useless for "everything after 12" (you'd read the whole shard). So each write also stores one **feed entry**, sorted by position:

```
0x80 0x05 | 00 00 00 00 00 00 00 11   ->  [2] {cdc}a "A"  {cdc}b <deleted>     shard 5, position 17, a transaction
0x80 0x05 | 00 00 00 00 00 00 00 12   ->  [1] {cdc}k "v"                         shard 5, position 18, a plain put
```

The prefix `0x8000 + shard` keeps the feed **outside every shard's version range** (versions start with `0x0000`–`0x000B`), so the M8 vacuum, which parses every key in a shard range as a version, never sees a feed entry. Writing the entry is three lines in M8's `writeVersions`:

```go
func (server *Server) writeVersions(shard int, writes []TxnWrite, txn bool) (uint64, error) {
	txnState := &server.state.Txn[shard]
	commitTs := txnState.Clock + 1
	puts := make([]kv.KV, 0, len(writes)+1)
	for _, write := range writes {
		puts = append(puts, kv.KV{Key: storageKey(shard, write.Key, commitTs), Value: encodeVersion(write.Value, write.Delete)})
	}
	puts = append(puts, kv.KV{Key: feedKey(shard, commitTs), Value: encodeEvent(txn, writes)}) // the event, in the same batch
	if err := writeAll(server.store, puts, nil); err != nil {                                     // one LSM batch: versions and event together
		return 0, err
	}
	txnState.Clock = commitTs
	server.signalFeed()                                                                            // wake long-polls waiting on this group
	return commitTs, nil
}
```

The event encoding is small and hand-written (`feed.go`): one byte (1 = plain write, 2 = transaction), then per write the key's length and bytes, one byte (1 = value, 2 = deleted), and the value's length and bytes.

Because the feed entries are ordinary keys in the store, everything M5–M8 built carries them:

| Where | What happens to the feed |
|---|---|
| Raft snapshot (and S3) | `Scan(nil, nil)` includes it; entries above the applied clock are left out, like versions (M8 review fix) |
| shard move | the fetch payload adds the shard's feed range **above the version watermark** and moves the floor up to the watermark; `install-shard` writes it; `delete-shard` deletes it |
| pod restart | replaying the log rewrites the same entries (an entry is a function of the log) |

## Reading the feed

Like I'm five: you hand the shopkeeper your last receipt number; they give you the receipts after it. If there aren't any yet, they wait a moment before saying "nothing new".

```go
func (server *Server) changesAfter(shard int, after uint64, limit int) (ChangeBatch, error) {
	if !server.state.serves(shard) {
		return ChangeBatch{}, ErrWrongGroup                    // 409: the router finds the owner (mid-move too)
	}
	txnState := server.state.Txn[shard]
	batch := ChangeBatch{Shard: shard, Events: []ChangeEvent{}, Clock: txnState.Clock, Floor: txnState.FeedFloor}
	if after < txnState.FeedFloor {
		return batch, ErrFeedTrimmed                           // 410: these events are gone, resync
	}
	if after >= txnState.Clock {
		return batch, nil                                      // nothing new (yet)
	}
	upTo := min(txnState.Clock, after+uint64(limit))           // never past the applied clock
	pairs, err := scanLimit(server.store, feedKey(shard, after+1), feedKey(shard, upTo+1), limit)
	...
	if uint64(len(pairs)) != upTo-after {
		return batch, errFeedHole                              // refuse loudly rather than skip silently
	}
	for index, pair := range pairs {
		_, timestamp, err := parseFeedKey(pair.Key)
		if err != nil || timestamp != after+1+uint64(index) {
			return batch, errFeedHole
		}
		...                                                    // decode, append
	}
	return batch, nil
}
```

Three details matter:

- **Capped at the applied clock.** The disk can hold entries the applied state doesn't include: a restarted pod keeps its LSM disk, and until Raft hands its persisted snapshot back to the state machine, the clock in memory is behind what's on disk. Reading only up to the *applied* clock means a replica only ever serves events its applied state includes.
- **No consensus round.** Like M8's snapshot reads: an event at or below the clock never changes, so the leader answers from its applied state without a log entry. Even a deposed leader answers a correct prefix.
- **The hole check.** The positions are dense, so the server knows exactly how many entries it must find. If one is missing (that's what the negative control's bug does), the read fails with 500 instead of returning the events after the hole.

### Long-poll, not a stream

`GET /changes/5?after=17` waits up to 1 s for the first new event. The wait happens **outside** the state lock, on a channel that the apply loop closes after every write:

```go
for {
	changed := server.feedSignal()                 // take the channel first, so a write right after the read still wakes us
	server.stateMu.RLock()
	batch, err := server.changesAfter(command.Shard, command.After, command.Limit)
	server.stateMu.RUnlock()
	if err != nil || len(batch.Events) > 0 {
		return batch, err
	}
	select {
	case <-changed:                                // something was written: read again
	case <-deadline.C:
		return batch, nil                          // 1 s, nothing new: an empty answer, the client asks again
	case <-ctx.Done():
		return batch, ctx.Err()
	}
}
```

Why not a never-ending chunked response or server-sent events? Every request in YAD goes through the M7 router, which forwards to the owner's leader with a 2 s budget and reads the whole answer before passing it on. A 1 s long-poll fits through that unchanged, including the hop guard (a forwarded request is answered where it lands, never forwarded again). The cost is one request per second per idle shard per consumer.

## Retention, and the way back

Like I'm five: the shop can't keep every receipt forever, so it throws away receipts older than two minutes. If you come back after three minutes, the shopkeeper says "too late for receipts: here's a photo of the shelves as they are now, start from receipt 412".

The feed would grow forever, and it rides along in every Raft snapshot and shard move. So the leader **trims** it through the log, like M8's vacuum:

```go
func (server *Server) applyTrimFeed(command Command) {
	for shard, proposed := range command.FeedFloors {
		if !server.state.serves(shard) {
			continue                                                       // a moving shard stays identical on both sides
		}
		txnState := &server.state.Txn[shard]
		floor := min(proposed, txnState.Watermark, txnState.FeedFloor+feedTrimChunk) // never past the watermark, at most 1024 per entry
		if floor <= txnState.FeedFloor {
			continue
		}
		keys := make([][]byte, 0, floor-txnState.FeedFloor)
		for position := txnState.FeedFloor + 1; position <= floor; position++ {
			keys = append(keys, feedKey(shard, position))                  // dense positions: the keys are known, no scan
		}
		...                                                                // delete them in one batch
		txnState.FeedFloor = floor
	}
}
```

The proposed floor is the shard clock the leader saw **2 minutes** ago (`ChangeRetention`). The floor (`FeedFloor`) is part of the shard's transaction state, so it moves with the shard and is in every snapshot.

The important rule is **floor ≤ version watermark**. A consumer whose position was trimmed resyncs like this:

1. `GET /changes/5/snapshot` → the shard's keys at position T (the current clock), page by page, all at the same T. This is an M8 snapshot read: it works as long as T ≥ the watermark.
2. Replace everything it knew about shard 5 with those keys.
3. Follow the feed **after T**.

Step 3 must never get "trimmed" again, and it can't: T ≥ watermark ≥ floor. Without the rule, a version retention longer than the feed retention would send a consumer into an endless resync loop.

### Holding the snapshot while it pages

Like I'm five: before you start copying the shelves into your notebook, you put a "please don't tidy past here" sign on them. The cleaner respects the sign. If you vanish, the sign falls off by itself after 30 seconds.

Step 1 has a trap the review found. Paging is an M8 snapshot read, and snapshots are only readable for 30 s (`VersionRetention`). A big shard, or a slow consumer, that pages for longer gets 410 on some page, and the client starts again from page 1, forever. So a resync first **holds** its position, through the log:

```go
func (server *Server) applyHold(command Command) applyResult {
	...
	at := command.Snapshot
	if at == latestPosition {
		at = txnState.Clock                                     // "now", as seen at this point of the log
	}
	switch {
	case at > txnState.Clock:
		result.err = ErrSnapshotAhead
		return result
	case at < txnState.Watermark:
		result.err = ErrSnapshotTooOld                          // too late to hold it
		return result
	}
	...
	txnState.Holds[command.ClientID] = snapshotHold{At: at, Until: command.ProposedAt + int64(resyncHoldTTL)}
	...
}
```

and the vacuum respects every hold that hasn't expired:

```go
txnState.expireHolds(command.ProposedAt)                        // holds whose Until is before this entry's time are dropped
if limit := min(watermark, txnState.Clock, txnState.lowestHold()); limit > txnState.Watermark {
	txnState.Watermark = limit                                  // never past a live hold
}
```

Time is the tricky part: replicas must agree on whether a hold expired, so nobody reads their own clock at apply time. The node that **proposes** an entry writes its wall clock into it (`ProposedAt`), and apply only compares numbers that are in the log. The client renews the hold every 10 s while it pages and releases it at the end (`POST /changes/S/hold?release=1`); if it disappears, the hold expires 30 s after its last renewal. Holds live in the shard's transaction state, so they move with the shard and are in every snapshot. `TestResyncOutlivesVersionRetention` pages 7 keys one at a time, 250 ms apart, under a 300 ms retention: it failed with "snapshot too old" before the hold and passes now, and the hold is released afterwards.

The Go client does all of this:

```go
func (store *RemoteStore) FollowShard(ctx context.Context, shard int, position uint64, fromSnapshot bool, consumer string, handler FeedHandler) error {
	resync := fromSnapshot
	for ctx.Err() == nil {
		if resync {
			at, pairs, err := store.SnapshotShard(shard)                // keys at one position, all pages
			...
			handler.Reset(shard, at, pairs)                             // the consumer replaces its view of the shard
			position, resync = at, false
		}
		batch, err := store.Changes(shard, position, maxChangesPerRead, maxChangesWait, consumer)
		switch {
		case errors.Is(err, ErrFeedTrimmed):
			resync = true                                               // 410: too far behind
			continue
		case errors.Is(err, ErrNoLeader):
			pause(ctx, followRetryPause)                                // election or move in progress: ask again
			continue
		case err != nil:
			return err                                                  // a server bug (like a hole): stop loudly
		}
		for _, event := range batch.Events {
			if event.Ts != position+1 {
				return fmt.Errorf("%w: shard %d position %d, next event %d", ErrFeedGap, shard, position, event.Ts)
			}
			handler.Apply(event)                                        // ...
			position = event.Ts                                         // the consumer's offset
		}
	}
	return ctx.Err()
}
```

**Exactly once, from the consumer's side.** The server only ever returns events after the position the consumer sends, and each position is one event. So if a consumer saves its position together with its derived data (in the same transaction, if the derived data is in a database), a crash and restart neither loses nor repeats an event. DDIA calls this keeping the **consumer offset**; Kafka stores it for you, here the consumer keeps it.

## The derived view

Like I'm five: the shop's manager wants a board that says "12 orders new, 3 paid, 7 shipped". Instead of counting the shelves every minute, she reads the receipts and moves one magnet per receipt.

`--demo cdc` writes orders under a fresh tag (`{shop-xxxx}order-N`) with transactions that move each order `new → paid → shipped` and sometimes cancel it (delete). A consumer started from a snapshot keeps `order → status` and a count per status, updated **only from the events**. At the end it compares its counts with a recount from a snapshot of the database at the same position. That is DDIA's "derived data" in miniature: the view is a function of the stream, and you can always rebuild it by replaying the stream (or a snapshot plus the stream).

## The tests

| Test | What it proves |
|---|---|
| `TestEveryWriteAppendsOneEvent` | put, delete and a transaction become positions 1, 2, 3; the transaction is one event with both writes |
| `TestChangesStopAtTheClock` | an entry on disk above the applied clock is neither served nor put into a snapshot |
| `TestChangesRefuseAHoleInTheFeed`, `TestDroppedMovedFeedLeavesAHole` | a missing entry is an error, never skipped |
| `TestFeedMovesWithTheShard` | the new owner serves the old events, then continues at the moved clock; `delete-shard` removes the old copy |
| `TestTrimNeverPassesTheWatermark`, `TestTrimIsBoundedPerEntry`, `TestTrimSkipsShardsNotServed` | the trimming rules |
| `TestChangesLongPollWakesOnWrite` | a waiting read answers soon after a write, or empty after the wait |
| `TestChangesSnapshotAtTimestamp` | paged keys at T see the old values after newer writes; 410 below the watermark |
| `TestConsumerRebuildsTheStateFromTheFeed` | 12 consumers (one per shard) rebuild the database through HTTP: 31 events, 0 resyncs |
| `TestConsumerResyncsAfterTrim` | a consumer at position 0 after trimming gets 410, resyncs, and ends equal |
| `TestChangeFeedUnderFaults` / `TestChangeFeedCatchesALostMove` | below (also run once by hand with a 1 s feed retention: 12 resyncs under faults, 0 problems) |
| `TestResyncOutlivesVersionRetention`, `TestSnapshotHoldCapsTheWatermarkUntilItExpires` | a resync paging longer than the version retention finishes; a hold caps the watermark until its time in the log runs out, and moves with the shard |
| `TestMovedFeedStartsAtTheWatermark` | a moved shard carries only the events above the watermark; a consumer below it gets 410 at the new owner and resyncs |
| `TestLeaderChangesFasterThanRetentionStillTrimAndVacuum` | a new leader every ~0.5 s with a 1 s retention still vacuums and trims |
| `TestChangeFeedTrimsAndResyncsUnderFaults` | the fault test with a 1 s feed retention and the slow consumer paused 2 s across the first move: it resyncs, everyone still ends equal |
| `TestBinaryKeysAndValuesSurviveTheFeedAndASnapshot` | non-UTF-8 keys and values come back byte for byte, through a snapshot paged one key at a time |
| `TestE2EChangeFeedSurvivesLeaderKillAndMove` | the same against the kind cluster |

**Under faults** (`cdc_faults_test.go`): two groups on the M3 unreliable transport, the M7 nemesis crashing and partitioning replicas, a killer crashing the `{cdc}` shard's leader every 0.7 s, and the controller moving that shard to the other group twice. Three writers do puts, deletes and two-key transactions on `{cdc}` keys and plain puts all over the key space. Three consumers: a live one on all 12 shards, a slow one (40 ms per event while the writers run) on the `{cdc}` shard, usually a few events behind when the shard moves (logged: e.g. 3 and 4, 10 and 7 events; once 0 and 0), and a late one that starts from position 0 after everything. After the writers stop, each consumer must be at the shard's clock, hold exactly the keys of a snapshot at that position and the values plain `GET`s return, and every event it applied must have been position + 1.

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| The fault test failed once: "slow consumer at 112, late consumer at 113" | After the writers stopped, a write that had **timed out** for its client was still committed later (a new leader commits its predecessor's entries), so the clock moved after "the end" | After the writers stop, one barrier write per shard through the current owner: once it is applied, nothing older can still arrive. Then wait for the consumers |
| The negative control took 69 s | After the first consumer stopped on the hole, the test still waited 20 s for each consumer to catch up | Once a problem is recorded, the remaining waits are 1 s |
| The e2e test said the slow consumer's lag was always 0 | The lag was computed **after** the read (clock − last event returned), and one read returns up to 1000 events, so a consumer was "caught up" the moment it asked, however slowly it then applied them | The lag is now clock − the position the consumer **asked from**; the final run showed up to 364 events |
| Review: a binary key would have been silently mangled, and could make a resync skip keys | JSON strings turn bytes that aren't UTF-8 into U+FFFD, including the snapshot's "next key" cursor, which then sorted after the real key | Such keys and values travel base64 with a flag, and the cursor is always base64 (`TestBinaryKeysAndValuesSurviveTheFeedAndASnapshot` failed before) |
| Review: the slow consumers' final drain depended on throughput | 30–40 ms per event after the writers stopped: twice the events and the 60 s catch-up would fail for no real reason | The slow consumer runs at full speed once the writers stop; the lag only matters during the moves, and the test now logs it there |
| Review: a resync longer than 30 s would loop forever | Paging reads at T, but the vacuum moved the watermark past T after 30 s; every later page got 410, and the client restarted from page 1 with no metric or log | A **hold** through the log: the watermark can't pass a held position until the hold expires (deterministically, by the time written into the log entries) |
| Review: a move or a Raft snapshot carried 2 minutes of every write | The fetch payload copied the whole feed, in one HTTP body with a 1 s per-server timeout | A move now carries only the events above the version watermark (consumers further behind resync at the new owner). Raft snapshots still carry the whole feed: dropping events there would give restored replicas a different floor from the others. Measured on the cluster: shard installs of up to 1731 stored pairs took 6–11 ms |
| Review: with elections less than 2 minutes apart, the feed never trimmed (and with elections every < 30 s, nothing was vacuumed) | Both leader loops (vacuum from M8, trim copied from it) threw their clock samples away when not leader, so a new leader waited a full retention before proposing | Every replica samples; only the leader proposes. `TestLeaderChangesFasterThanRetentionStillTrimAndVacuum` failed 2 of 3 runs before (41 leader changes, nothing trimmed) |
| A design trap avoided: letting an M8 snapshot load | Gob would decode it happily: a clock of, say, 40 and no feed entries, so a consumer from 0 would get nothing for 1–40 and no error | Snapshot format 9; an M8 snapshot is refused (`TestSnapshotRefusesFormat8`) |

---

## Limits (on purpose), and what's next

- **No order across shards.** Positions of different shards are unrelated; "all shards" is 12 independent cursors. A transaction is one shard, so its writes are always one event.
- **Retention is 2 minutes** (`ChangeRetention`), but a **shard move** keeps only the events above the version watermark (30 s): a consumer more than 30 s behind when its shard moves resyncs. Every write is stored twice for 2 minutes (version + event), and Raft snapshots and S3 carry all of it.
- **Shard transfers are one HTTP body with a 1 s timeout per server.** A shard whose payload (versions newer than the watermark, the newest version of every key, and 30 s of events) can't be fetched in a second can't move. At e2e load a payload was at most ~1700 pairs and took ~10 ms to install.
- **A resync hold lasts 30 s past its last renewal.** A consumer that stops renewing (crashed) holds back the vacuum of its shard for at most 30 s.
- **Long-poll, not push**: about one request per second per idle shard per consumer.
- **Reads go to the leader** (like snapshot reads). A deposed leader still in a partition answers a correct but stale prefix until it learns it lost; follower reads are M9b.
- **JSON on the wire.** A key or value that isn't UTF-8 text travels base64 with `"base64":true` (the Go client decodes it), so binary keys survive; the snapshot cursor `next` is always base64.
- **The consumer keeps its own position.** No consumer groups or server-side offsets (Kafka has both); `consumer=NAME` is only for the lag metric, which each pod forgets 60 s after the consumer's last read there.
- **No upgrade in place from M8**: an M8 snapshot has a clock but no feed, so a consumer at 0 would silently miss everything before it. Format 9 refuses it: `make down && make up`.
- **Next (M9b): follower reads with leader leases.**

---

## Glossary

| Word | Meaning |
|---|---|
| CDC | Change data capture: the database's committed writes, as a stream other systems can follow |
| Event | One committed write: a put, a delete, or a whole transaction |
| Position (offset) | An event's number in its shard's feed: its commit timestamp |
| Floor | Positions at or below it were trimmed; reading after a position below it gets 410 |
| Resync | Rebuild from a snapshot at position T, then follow the feed after T |
| Long-poll | A read that waits a little for new data before answering "nothing yet" |
| Derived view | Data computed from the stream (a count, an index, a cache), rebuildable by replaying it |
