# M9b — Reads without the log: ReadIndex, leases, followers

*Milestone: M9b · Date: 2026-12-12 · DDIA ch 9 (linearizability), ch 8 (unreliable clocks, process pauses) · Raft thesis §6.4*

## The result

- **A plain `GET` no longer writes a log entry.** Until now every read was a Raft log entry: replicated to a majority, written to disk, applied in order. Now a client picks one of four paths with `?read=`, and three of them skip the log:

| `read=` | Who answers | Cost per read | Served in (kind, idle) | Served in (kind, one writer on the key) | Assumes |
|---|---|---|---|---|---|
| `log` | the owner's leader | one log entry: a majority round trip, a disk write (fsync) on each replica, and the next apply tick | 25 ms | 32 ms | nothing |
| `readindex` (default) | the owner's leader | one heartbeat round to a majority | 0.15 ms | 8.5 ms | nothing |
| `lease` (opt-in) | the owner's leader | nothing: it answers from memory | 0.021 ms | 0.58 ms | the leader's clock never runs more than 50 ms per 150 ms slower than a follower's, and never stops |
| `follower` | any replica of the owning group | a request to the leader (which does a heartbeat round) | 0.26 ms | 8.5 ms | nothing |

(Mean time the serving pod spent on a read, from `yad_read_duration_seconds`, 300 sequential reads of one key per path. Seen from the client through `127.0.0.1:8080` the idle medians are 39.9 ms for `log` and 0.52–0.53 ms for the other three: on one machine the HTTP hop dominates. Idle `follower` reads all landed on the leader, which counts them as `readindex`.)

- **Follower reads spread the load.** A `read=follower` request that lands on a replica of the owning group is answered there; one that lands elsewhere is forwarded round-robin over the group's three replicas, not to the leader. M8 snapshot reads and M9a feed reads can be served by followers too.
- **The clock assumption is explicit, opt-in and tested.** A GET without `read=` uses ReadIndex (`--default-read`); a lease is used only when the client asks for `read=lease`, and `--lease-reads=false` turns even that into ReadIndex. `--max-clock-drift` (default 50 ms) is the margin. A test freezes the leader's clock, cuts it off, lets the others elect a new leader and write, and shows the old leader serving the **old value** from its lease, while the same read through ReadIndex gets no answer at all.

On the kind cluster, from `make down` (28 s) + `make up` (3 min 39 s, two groups + controller), the whole e2e suite passed (12 of 12, 397 s):

| Test | Result |
|---|---|
| `TestE2EReadsSpreadAcrossPodsUnderChaos`: 8 clients through `127.0.0.1:8080` for 45 s, two per read path, while Chaos Mesh partitions and slows pods and a leader pod is killed every 20 s | **3549 operations, checker `ok`**; 2 leader kills (`yad-g1-1`, `yad-g2-1`), 2 partitions; reads answered: log 401, readindex 468, lease 473, follower 429. **Every one of the 6 data pods served follower reads** (group 1: 59, 42, 12; group 2: 68, 10, 74), and only the leaders served the others |
| `TestE2EReadLatencyByPath` | the table above |
| After the fix pass (rolling `make up` with `--default-read=readindex`, four data groups by then) | reads under chaos: **5376 operations, checker `ok`**, 2 leader kills; reads answered log 570, readindex 719, lease 750, follower 610; every data pod of groups 1 to 3 served follower reads. Latency then: idle 32 / 0.15 / 0.018 / 0.29 ms, with a writer 29 / 8.6 / 1.1 / 9.7 ms; the table at the top is from the last run (bc9f005), whose first 8 tests passed (reads under chaos 6152 operations `ok`, chaos 7728 operations `ok`, change feed `ok`) before the machine ran low on memory and the run was stopped during add-group. Chaos 6466 operations `ok`; S3 restore at index 10687, caught up in 7 s; add-group (3 → 4 groups) 6520 operations `ok`, settled in 20 s; bank 736 commits; the change-feed test failed once on its first look at the controller right after the restart (it saw fewer than two groups for a minute) and passed on its own run |
| Final run, after the controller fix (dec5a55), from `make down` + `make up` (3 min 51 s, two groups + controller) | the whole suite passed in 429 s: reads under chaos 5379 operations, checker `ok`; chaos 7921 operations `ok` (one of the leader kills hit the controller leader); S3 restore at index 6540, caught up in 7 s; add-group (2 → 3) 6880 operations `ok`, settled in 22 s; bank 720 commits; change feed `ok`. Before the run, deleting all three controller pods at once gave no answer for about a second, then config 2 on every replica, never config 0 |
| Every M4–M9a e2e test | chaos: 4756 operations, checker `ok`, 3 leader kills; wiped node restored from S3 at index 5723, caught up in 7 s; add-group (2 → 3 groups) 4998 operations, checker `ok`, settled in 29 s; bank: 406 commits, 239 audits, total 800; change feed under a leader kill and a move: pass |

- In-process, on the M3 unreliable transport (10% of messages dropped, delays up to 27 ms, 5% delayed up to 2 s) with replicas crashed and partitioned and leaders crashed on purpose, five clients picked a random read path for every get (follower reads on a random replica): **919 operations, 2 leader kills, reads asked for log 89 / readindex 93 / lease 80 / follower 67, and 112 answers the servers counted on the lease path (retried attempts included), checker `ok`** (numbers from the fix-pass run). The same test with followers that skip the ReadIndex step (a test-only bug) is caught as **illegal** on the first try, and a lease read on a cut-off leader returns the stale value as soon as the voters drop their vote promise (a second test-only bug), with every clock honest.
- `go test -race -short ./...`: 36 new tests (plus 2 e2e) after the fix pass; kvraft takes about 159 s under `-race` (was 123 s before M9b), raft 114 s.

![The lease ends before any follower may vote again](../images/lease-timeline.svg)

---

## Why reads went through the log

Like I'm five: the class has one teacher who keeps the attendance book. If you ask a teacher "is Sam here?", you want the answer from the teacher who has the book *now*, not from one who left the room five minutes ago and doesn't know there's a new teacher.

DDIA ch 9 calls this **linearizability**: once any client has seen a write (or a read of it), every later read must see it too, as if there were one copy. A Raft leader has every committed write, so "ask the leader" sounds enough. It isn't: a leader that's been cut off by a partition **still thinks it's leader** until it notices (M3's check-quorum takes up to 300 ms), while the other side has already elected a new one and accepted writes. A read answered by the old leader in that window is stale.

Putting the read in the log fixes this the slow way: the entry only commits if a majority accepts it in the leader's term, which a deposed leader can't get. M3 to M9a did exactly that. Raft's thesis (§6.4) gives two cheaper ways.

## ReadIndex: ask a majority "am I still the leader?"

Like I'm five: before answering, the teacher shouts "everyone who still thinks I'm the teacher, raise your hand!" If more than half the class raises a hand, nobody else can be teacher right now, so the book is current.

```go
func (node *Node) leaderReadIndex(ctx context.Context) (int, error) {
	node.mu.Lock()
	...                                                     // not leader -> ErrNotLeader; nothing of this term committed -> ErrLeaderNotReady
	index, term := node.commitIndex, node.currentTerm       // 1. note the commit index first
	round := node.readRound + 1                             // 2. we need a round that STARTS after this call
	node.mu.Unlock()

	for {
		node.mu.Lock()
		if node.role != Leader || node.currentTerm != term {
			node.mu.Unlock()
			return 0, ErrNotLeader                          // stepped down meanwhile
		}
		if node.roundAcked(round) {                         // 4. a majority acked a heartbeat of this round or a later one
			node.mu.Unlock()
			return index, nil
		}
		if node.readRound < round && !node.readRoundInFlight() {
			node.readRound = round                          // 3. nobody started it yet: we do
			node.readRoundStarted = node.now()
			peers := node.otherPeers()
			node.mu.Unlock()
			for _, peerID := range peers {
				go node.sendReadHeartbeat(peerID, round)    //    an EMPTY AppendEntries: no entries, never a snapshot
			}
			continue
		}
		...                                                 // wait for the next ack, at most one heartbeat interval, then look again
	}
}
```

**Rounds are shared.** The first version sent its own replication round per call, and that round was the normal `replicateTo`, which carries the log tail and, to a lagging follower, a whole InstallSnapshot: 500 concurrent follower reads plus one lagging follower would have sent 500 snapshots. Now at most one read round is in flight. Calls that arrive while it is out need a round that starts after them, so they wait for it to finish (or to be given up after two heartbeat intervals), and then one of them starts the next round for all of them. Read rounds send empty heartbeats only; catching a lagging follower up stays the job of the normal heartbeat. `TestConcurrentReadIndexCallsShareRounds`: 200 concurrent calls against a leader with a lagging follower sent 200 AppendEntries and 200 InstallSnapshots before, and now a handful of AppendEntries and none.

Then kvraft waits until **its own** applied index reaches `index` and reads its state. Three details matter:

| Detail | Why |
|---|---|
| Note the commit index **before** the heartbeat round | every write acknowledged before the read arrived is at or below it; the round then proves no other leader existed at that moment |
| Count acks by **round number**, not by time | each AppendEntries remembers the round it was built in; a reply to a heartbeat sent before the read doesn't count. No clocks are involved, so ReadIndex is safe however wrong the clocks are |
| Refuse until an entry of the **current term** is committed | a new leader's commit index can be behind what the old leader acknowledged (Raft only commits old entries indirectly). Raft papers add a no-op entry at election. YAD didn't at first (it shifts every log index in the Raft tests and sends empty entries to the state machines), so the first read after an election went through the log, which commits an entry of the new term, and the next one used ReadIndex. Since a stuck shard move after M9 it does (see [ch05-09](ch05-09.md), "The other half of Figure 8"): the window is now about a millisecond, and a read that lands inside it still falls back to the log |

**Wait on the state machine, not on Raft.** Raft's own `lastApplied` counts entries handed to the apply channel, not entries kvraft has finished applying, and after a restart it already equals the snapshot index before the snapshot is installed. So kvraft keeps its own `appliedIndex`, set under `stateMu` after each entry (and to the snapshot index when it installs one), plus a channel closed on every change; a read waits on that, then checks it still serves the shard and reads under one lock.

## Follower reads: ask the leader for the index, read locally

Like I'm five: a classmate who has a photocopy of the book asks the teacher "what page are you on?" (the teacher does the hand-raise), turns to at least that page in the copy, and answers.

A follower can't confirm leadership, but it can ask the leader for a read index over a new Raft RPC (`ReadIndex`, on the same `Transport` as AppendEntries, so test partitions and dropped messages apply to it), wait until it has applied that far, and answer from its own state. The follower's log up to that index is identical to the leader's (Raft's log matching), so its state there is the state the leader would read. A follower that can't reach a leader answers 421 and the router tries the next replica.

**Routing.** `read=follower` changes one thing in the M7 router: instead of the leader, it picks the owning group's servers round-robin, and a replica of the owning group answers itself first:

```go
if isFollowerRead(command) && len(servers) > 0 {
	address = router.anyServer(servers)                                          // round-robin over the group, not the leader
	local = ownGroup && (attempt == 0 || address == router.peerHTTP[router.selfID]) // a replica of the owner answers itself
}
```

**Snapshot and feed reads on followers.** M8 snapshot reads (`?snapshot=S`) and M9a feed reads never needed the log: versions and events at or below the applied clock never change. With `read=follower` any replica of the owner answers them. If S is ahead of a lagging follower's clock, it waits up to 1 s for its apply loop to catch up (on the same applied-index channel), then answers 503. A feed read on a follower returns events up to *its* clock: an older but correct prefix, which a consumer can't tell from "nothing new yet".

## Leases: trust the clock instead of asking

Like I'm five: the class promises "after we raise our hands for you, none of us will vote for a new teacher for 150 seconds." So for the next 100 seconds, the teacher answers without asking again. The 50 seconds in between are for watches that run a bit fast or slow.

ReadIndex still costs a round trip per read. A **lease** removes it: if a majority acked a heartbeat the leader sent at time T, and none of them will help elect anyone else until T + 150 ms, then until T + 150 ms the leader is the only leader. The leader serves reads from its applied state until `T + ElectionTimeoutMin − MaxClockDrift`:

```go
func (node *Node) leaseExpiry() time.Time {
	if !node.config.LeaseReads || node.role != Leader {
		return time.Time{}
	}
	sends := make([]time.Time, 0, len(node.config.Peers))
	for _, peerID := range node.otherPeers() {
		sends = append(sends, node.ackedSendTime[peerID])              // when we SENT the newest heartbeat each peer acked
	}
	slices.SortFunc(sends, func(first, second time.Time) int { return second.Compare(first) })
	othersNeeded := node.majority() - 1                                // we count ourselves
	...
	oldestOfMajority := sends[othersNeeded-1]                          // the majority's weakest promise
	if oldestOfMajority.IsZero() {
		return time.Time{}
	}
	return oldestOfMajority.Add(node.leaseDuration())                  // ElectionTimeoutMin - MaxClockDrift
}
```

### The safety argument, step by step

1. The leader sends a heartbeat at T (its clock) and remembers T with the request. When the reply comes back (any reply in the same term: even a failed log match means "you are my leader"), `ackedSendTime[peer] = T`. Anchoring at the **send** time, not the reply time, matters: the follower's promise starts when it *received* the heartbeat, which is after T but maybe long before the reply arrives (`TestLeaseAnchorsAtSendTime`).
2. The follower received it at r ≥ T and from then on keeps the **vote promise**: for `ElectionTimeoutMin` (150 ms) after hearing from a leader it grants no pre-vote and no vote, and doesn't even take the candidate's higher term.
3. A new leader needs votes from a majority. Every majority shares at least one node with the majority that acked T, so no one can win before r + 150 ms ≥ T + 150 ms.
4. The leader's lease ends at T + 150 ms − 50 ms on its own clock. As long as the leader's 100 ms doesn't take longer in real time than the follower's 150 ms (the leader's clock runs at most a third slower, and doesn't stop), the lease always ends first.

Step 2 needed three fixes in M3's Raft, all in `node.go`:

| Gap | What could happen | Fix |
|---|---|---|
| Only **pre-votes** checked "heard from a leader recently"; real votes didn't | a follower grants a pre-vote, then a late heartbeat arrives (the leader now counts it in its lease), then it grants the real vote | `HandleRequestVote` ignores a real vote request the same way, before taking its term (`TestNoVoteWithinTheLeaseWindow`) |
| The candidate voted for itself after the pre-vote round without re-checking | a heartbeat lands between the pre-vote and `campaign` | `campaign` re-checks under the lock |
| A restarted node forgot when it last heard from a leader | it acked a heartbeat, crashed, came back 10 ms later and voted at once | booting with persisted state counts as "just heard from a leader" (`TestRestartedNodeKeepsTheVotePromise`) |

The promise is always on, leases or not; the cost is that a restarted node waits 150 ms before it votes.

A lease read also needs an entry of its own term committed (same reason as ReadIndex), and it **re-checks the lease after reading**:

```go
case mode == ReadLease:
	if index, term, held := server.node.LeaseRead(); held {
		value, err := server.readAt(ctx, index, command)   // wait until applied >= index, then read
		if server.node.LeaseHeld(term) {                   // still the lease of the same term AFTER reading?
			return value, pathLease, err
		}
	}                                                      // no lease (or it ran out while we read): ReadIndex
```

The re-check closes one process pause (DDIA ch 8's GC pause): if the process stalls between the first check and reading the state, the read could otherwise happen after the lease ran out. A pause *after* reading only delays the answer, and a delayed answer is still linearizable (the read happened while the leader was the only leader).

### What breaks when the drift bound is wrong

Like I'm five: if the teacher's watch stops, she thinks it's still "second 10" of her 100 seconds forever. The class has long voted for a new teacher, who wrote new names in a new book, and she keeps answering from the old one.

`TestLeaseReadIsStaleWhenTheClockLies` builds exactly that with an injectable clock (`raft.Config.Clock`, used by every timer in `node.go`):

| Arm | Old leader's clock | Read path | Result |
|---|---|---|---|
| 1 | frozen right after it took a lease | `lease` | `"old"`, while the new leader has acknowledged `"new"`: **a stale read** |
| 2 | frozen | `readindex` | `not the leader` after 1 s: the heartbeat round gets no answers, whatever the clock says |
| 3 | honest | `lease` | `not the leader`: the lease ran out ~100 ms after the last ack, before the new leader was elected, so it fell back to ReadIndex, which failed |

A frozen clock is the extreme of a clock that runs slow, and of a long process pause (a stopped VM, a GC pause, a laptop lid). DDIA's point is that these happen, and nothing in the process can notice from the inside. So leases are a trade: no round trip per read, in exchange for an assumption about time. On the kind cluster every pod shares one kernel clock; across machines, 50 ms per 150 ms (a third) is far more than real crystal drift, but it says nothing about a clock that stops while a VM is suspended.

That is why the lease is **opt-in**. The first version made `lease` the default; the review overturned it. A lease that fails doesn't fail loudly: it returns stale data that looks exactly like good data, and the realistic trigger (a frozen VM) is the one the test above demonstrates. ReadIndex already costs about 0.15 ms on an idle cluster, so the default is `readindex`, and a client that wants the lease's last fraction of a millisecond asks for it with `read=lease`.

Note which direction is dangerous: a leader clock that runs **fast** only ends its lease early (a wasted ReadIndex round). The danger is a leader clock that runs **slower** than a follower's, so the leader's "100 ms" lasts longer in real time than the follower's 150 ms, or stops altogether. If that worries you, `--lease-reads=false`: `lease` reads then use ReadIndex.

## Metrics and dashboard

| Metric | Meaning |
|---|---|
| `yad_reads_total{group,operation,path}` | reads served **by this pod**: `get` by `log`/`readindex`/`lease`/`follower`, and `snapshot-get`/`changes`/`changes-snapshot` by `leader`/`follower` |
| `yad_read_duration_seconds{group,path}` | how long this pod took to serve a get (routing not included) |
| `yad_raft_lease_held{group}` | 1 on a leader holding a lease |

Panels: "Reads per second by path", "Read latency p99 by path", "Leader lease held (per pod)".

## The tests

| Test | What it proves |
|---|---|
| `TestNoVoteWithinTheLeaseWindow`, `TestRestartedNodeKeepsTheVotePromise`, `TestFreshNodeVotesAtOnce` | the vote promise |
| `TestLeaseAnchorsAtSendTime`, `TestNewLeaderHasNoLeaseUntilItCommits`, `TestLeaseOffNeverHeld`, `TestDriftAsLongAsTheElectionTimeoutIsRefused`, `TestLeaseLapsesWithoutAcks` | the lease rules (with a manual clock) |
| `TestReadIndexNeedsAQuorumRound`, `TestReadIndexNotReadyBeforeACurrentTermCommit`, `TestFollowerReadIndexAsksTheLeader`, `TestReadIndexOverRPC` | ReadIndex, on the leader and through a follower |
| `TestEveryReadPathSeesTheLastWrite` | 20 rounds of "write, then read on every path on every replica": each read sees the write just acknowledged (a follower read waits for its apply loop) |
| `TestLeaseReadFallsBackToReadIndex`, `TestFirstReadAfterElectionGoesThroughTheLog` | the fallbacks |
| `TestFollowerSnapshotReadWaitsForItsClock`, `TestFollowerSnapshotReadAheadOfItsClockGivesUp`, `TestChangesFromAFollower` | snapshot and feed reads on followers |
| `TestFollowerReadsSpreadAcrossReplicas` | 30 follower reads sent to group 1 for a group 2 key: all three replicas of group 2 served some |
| `TestReadMetricsAndBadReadMode` | the metrics; `read=sometimes` is 400 |
| `TestLinearizableOnEveryReadPathUnderFaults` | above: every path mixed, nemesis + leader kills, checker ok |
| `TestCheckerCatchesFollowerReadsWithoutReadIndex` | the negative control |
| `TestLeaseReadIsStaleWhenTheClockLies` | the three arms above (the honest arm also checks the old leader no longer holds a lease when it is asked) |
| `TestLeaseIsUnsafeWithoutTheVotePromise`, `TestVotePromiseKeepsOtherLeadersOutDuringTheLease` | lease negative control: without the promise a challenger is elected and commits while the old leader still holds its lease; with it, the challenger gets no votes |
| `TestLeaderLosesItsLeaseWhenItStepsDownForAVote` | a leader that takes a higher term from a vote request no longer holds its old lease |
| `TestConcurrentReadIndexCallsShareRounds` | 200 concurrent ReadIndex calls share a few empty rounds and send no snapshot |
| `TestFollowerReadsDoNotMisleadTheRouterAboutTheLeader` | writes after follower reads still go straight to the leader |
| `TestReadWithoutAModeUsesReadIndex`, `TestServerDefaultReadModeIsConfigurable` | no lease unless asked |
| `TestShardedLinearizableUnderMigration` (M7) | its four clients now read through `log`, `readindex`, `lease` and `follower` while shards move under the nemesis |
| `TestE2EReadsSpreadAcrossPodsUnderChaos`, `TestE2EReadLatencyByPath` | on the kind cluster |

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| ReadIndex measured **41 ms**, as slow as a log read | every follower wrote its Raft state to disk with an **fsync on every AppendEntries**, including empty heartbeats; a ReadIndex round is a heartbeat, so it waited for a follower's fsync | a follower saves only when the AppendEntries changed its log (term and vote changes already save themselves): ReadIndex went to **0.14 ms** served-side (`TestHeartbeatWithNothingNewWritesNothingToDisk` failed first). The same fix makes every idle heartbeat cheaper since M2 |
| A lease read was counted as `lease` when it had actually fallen back to ReadIndex | the path label came from the requested mode, not from what happened | the label comes from the branch that answered (`TestLeaseReadFallsBackToReadIndex` failed first) |
| M5's `TestRestoredNodeWaitsUntilCaughtUp` failed: "a caught-up node refused a valid vote in a later term" | the test had just sent the node an AppendEntries; with the vote promise, refusing is now correct | the test lets the leader go quiet first (`lastLeaderContact` reset), which is what it meant |
| Design trap: waiting on `node.Progress()` | Raft's `lastApplied` runs ahead of the state machine (and equals the snapshot index before the snapshot is installed) | kvraft's own applied index, moved under `stateMu` |
| Review: a follower read made the router forget the leader | after a forwarded follower read, the router remembered the replica it picked round-robin as the group's "leader", so the next write went to a follower and bounced with 421 | follower reads never update the leader cache (`TestFollowerReadsDoNotMisleadTheRouterAboutTheLeader`: 6 bounced writes before, 0 after) |
| Review: one replication round per ReadIndex call | each call ran the normal `replicateTo`, log tail and snapshots included | shared, empty read rounds (above) |
| Review: the fault test couldn't see a broken lease | it counted the path the client asked for, not the one that answered; and the servers' own counts vanish when the nemesis crashes a server, so the first fix counted 0 lease reads out of 80 asked | it sums the lease reads of every server instance ever started (112 in a run) and fails on 0; and a lease negative control: `TestLeaseIsUnsafeWithoutTheVotePromise` drops the vote promise (test-only) and shows another leader committing a write while the old one still holds its lease, with honest clocks |
| The shard controller answered **config 0** after all three replicas restarted together (found by a failed e2e run after a rolling `make up`) | `/ctrl/query` read the replica's local state; after a restart that is empty until Raft re-applies the log, and Raft only does that once an entry of the new term commits. YAD has no election no-op and the controller rarely gets writes, so every replica said "no groups" until someone joined a group | the controller leader commits a no-op entry (in the controller's log only, not in Raft, so data-group log indices don't move) as soon as it takes office (later replaced: every Raft leader now appends one, and the controller's loop was deleted), and `/ctrl/query` became a ReadIndex read: it answers once this replica has applied everything committed when the query arrived, or 503 "not ready", which clients treat like an unreachable replica. A config the replica already has is answered at once, because configs never change. `TestControllerAfterAFullRestartNeverAnswersAnOldConfig` (in-process, restart all three) saw config 0 before and only config 2 after |
| Review: `lease` was the default | a lease failure is silent | default `readindex`; `lease` is asked for (above) |
| Design trap: the lease anchored at `lastReply` | that's the time the reply arrived (and `becomeLeader` pre-fills it with "now") | a separate `ackedSendTime` per peer, cleared at every election |

---

## Limits (on purpose), and what's next

- **A lease is only as good as the clocks.** Go measures the lease with the monotonic clock, so a pause that the clock *sees* (GC, a slow scheduler) is harmless: the re-check after reading catches it. What the lease can't survive is a clock that runs slower than a follower's by more than the margin, or one that stops while the process is frozen (some VM suspends do this) — the frozen-clock test. That is why reads use ReadIndex unless the client asks for `read=lease`.
- ~~**No election no-op**~~: added after M9. A new leader appends an empty entry, so ReadIndex and leases are ready about a millisecond after an election. `TestFirstReadAfterElectionGoesThroughTheLog` holds back entry replication to keep that window open, and checks a read inside it still goes through the log.
- **ReadIndex under writes costs ~8.5 ms**, not 0.15. Read rounds now send empty heartbeats (fix pass). I haven't measured where the time goes; the likely parts are the 10 ms apply tick the read waits for once it has its index, and an empty heartbeat waiting on the follower behind a replication call that is writing to disk. etcd applies as soon as the commit index moves; YAD doesn't (yet). A lease read under the same writer took 0.58 ms.
- **A follower read costs a request to the leader**: it spreads the reading (and the disk/CPU of answering) but not the leader's heartbeat round.
- **Feed and snapshot reads on a lagging follower** return an older prefix; a consumer on a partitioned follower waits until the router gives up on it.
- **Lease and ReadIndex are per group**; a read is one key in one shard. Transactions (M8) still begin and commit through the log.

---

## Glossary

| Word | Meaning |
|---|---|
| Linearizable read | a read that sees every write acknowledged before it started, as if there were one copy |
| ReadIndex | the commit index a leader confirmed, with one heartbeat round, while it was still leader; a read waits until it has applied that far |
| Lease | a time window in which a leader knows no other leader can exist, because a majority promised not to vote |
| Vote promise | a node that heard from a leader less than `ElectionTimeoutMin` ago grants no vote and no pre-vote |
| Clock drift | two clocks measuring the same interval differently; here: how much longer the leader's 100 ms may last than a follower's 150 ms |
| Process pause | the process stops running (GC, VM migration, a laptop lid) and can't notice it did |
| Follower read | a replica that isn't the leader answers, after learning the leader's read index |
