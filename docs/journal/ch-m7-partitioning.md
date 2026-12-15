# M7 — Add a group, shards move live

*Milestone: M7 · Date: 2026-12-11 · DDIA ch 6 (partitioning), ch 9 (linearizability across a move)*

## The result

- **The key space is split into 12 shards**, and the shards are spread over several **replica groups**. Each group is its own 3-pod Raft group, exactly the M2–M6 Raft, unchanged. A fresh `make up` now starts two groups (`yad-g1`, `yad-g2`, 6 shards each) and a **shard controller** (`yad-ctrl`, a third Raft group whose only job is to remember who owns which shard).
- **`make add-group` adds a group to the running cluster.** Its leader joins the controller by itself, the controller moves as few shards as possible to it (2 → 3 groups: 4 of 12 shards move, 2 from each old group), and the groups hand those shards over while clients keep writing.
- `TestE2EAddNodeShardsMoveLive` runs the M6 workload (6 recording clients, 30 keys, through `127.0.0.1:8080`) for the whole move, then checks the history for linearizability, reads back every acknowledged write, and asks the new group's leader **directly** (no forwarding) for the keys it now owns.

| Run | Groups | Config | Shards moved | New group owns | `make add-group` (OpenTofu) | Add → every group settled | Operations | Writes with unknown outcome | Checker | Marker keys the new leader served itself |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 2 → 3 | 2 → 3 | 4 | 4, 5, 10, 11 | 22 s | 23 s | 2974 | 0 | ok | 40 / 40 |
| 2 | 3 → 4 | 3 → 4 | 3 | 3, 9, 11 | 30 s | 36 s | 3688 | 0 | ok | 31 / 31 |
| 3 (fresh `make up`) | 2 → 3 | 2 → 3 | 4 | 4, 5, 10, 11 | 36 s | 37 s | 3202 | 1 | ok | 41 / 41 |
| 4 (same cluster, whole suite) | 3 → 4 | 3 → 4 | 3 | 3, 9, 11 | 27 s | 34 s | 3758 | 0 | ok | 36 / 36 |
| 5 (fresh `make up`, final code, whole suite) | 2 → 3 | 2 → 3 | 4 | 4, 5, 10, 11 | 37 s | 39 s | 3717 | 0 | ok | 37 / 37 |
| 6 (after the review fixes, whole suite) | 3 → 4 | 3 → 4 | 3 | 3, 9, 11 | 25 s | 27 s | 3412 | 0 | ok | 33 / 33 |

Most of "add → settled" is OpenTofu and Helm (refresh, roll out 3 new pods, wait until they're ready). Once the new pods are up, the shards themselves move in about a second: in the 9-process test without Kubernetes, start of group 2 → 6 shards moved and served took **1.0 s**. Every acknowledged marker write (120 per run) was read back.

- `make down` + `make up` from zero: **3 min 30 s** (two groups + controller, 9 YAD pods). Then the whole e2e suite passes (runs 3 and 4 above; run 3 needed one retry of the new test after OpenTofu's provider registry timed out, see "what went wrong"); `tofu plan` says **No changes**.
- The M6 chaos test, now per group (leaders of every group and of the controller are killed in turn): 4018 and 2777 operations, checker `ok`, at most one leader per term in every group at every Prometheus step.

- Every earlier e2e test (leader pod deleted, restart all, wiped node restores from S3, linearizable under Chaos Mesh) passes on the sharded cluster.
- In-process, without Kubernetes: 3 groups join, one leaves, rejoins, and a shard is moved by hand while a nemesis crashes and partitions nodes inside the groups; the checker says `ok` (500–2000 operations per run). The same scenario with the duplicate table **not** moved with the shard is caught by the checker as illegal.

![make add-group under load: group 3 joins and the stacked shards panel goes from 6/6 to 4/4/4](../images/shards-move.gif)

```mermaid
flowchart LR
    client["client<br/>127.0.0.1:8080"] --> any["any data pod<br/>(routes by shard)"]
    any -- "forward to the owner's leader" --> g1
    any --> g2
    any --> g3
    subgraph g1["group 1 (yad-g1-0..2)"]
        s1["shards 0–3"]
    end
    subgraph g2["group 2 (yad-g2-0..2)"]
        s2["shards 6–9"]
    end
    subgraph g3["group 3 (yad-g3-0..2), added live"]
        s3["shards 4, 5, 10, 11"]
    end
    ctrl["shard controller<br/>(yad-ctrl-0..2, Raft)<br/>config N: shard → group"]
    g1 -. "poll config N+1" .-> ctrl
    g2 -.-> ctrl
    g3 -. "Join" .-> ctrl
    g3 -- "pull shard + duplicate table" --> g1
    g3 -- "pull" --> g2
```

---

## Partitioning: why hash, why 12

Like I'm five: one librarian can only carry so many books. Give each of several librarians a few shelves. Now you need a rule that says which shelf a book goes on, and a way to hand shelves over when a new librarian starts.

DDIA ch 6 offers two rules:

| Rule | How a key finds its shard | Good at | Bad at |
|---|---|---|---|
| **Key ranges** (`a–f`, `g–m`, …) | compare the key with the boundaries | range scans: neighbouring keys sit together | hot spots (all keys starting with `user-2026-…` land together); needs splitting and merging ranges as data grows |
| **Hash** (`hash(key) mod N`) | hash the key | spreading load evenly, no splitting | range scans: neighbours are scattered over every shard |

YAD uses **hash partitioning with a fixed number of shards**: `shard = FNV-1a(key) mod 12`. "Fixed" is the trick from DDIA: never `mod (number of groups)`, because then adding a group would move almost every key. With 12 fixed shards, adding a group moves whole shards and never re-hashes a key. 12 splits evenly over 1, 2, 3, 4 and 6 groups.

What it costs later: range scans over the whole key space would have to ask all 12 shards (they're only a wish for now). M8's transactions stay inside one shard (spec: single-shard snapshot isolation), so hashing doesn't hurt them. M9a's change stream is per group, so it doesn't need key order either.

```go
func ShardOf(key []byte) int {
	hash := fnv.New32a()          // a fast, well-spread 32-bit hash
	hash.Write(key)
	return int(hash.Sum32() % NumShards) // NumShards = 12, fixed forever
}
```

## The shard controller

Like I'm five: a noticeboard in the staff room. Every change to "who owns which shelf" is written as a new numbered sheet; old sheets are never erased. Everyone reads the board, nobody argues.

The controller keeps a list of **configs**. Config N says, for each of the 12 shards, which group owns it, and for each group, the addresses of its pods:

```go
type Config struct {
	Num    int                // 0, 1, 2, ... never reused
	Shards [NumShards]int     // shard -> group ID (0 = nobody)
	Groups map[int][]string   // group ID -> its pods' HTTP addresses
}
```

`Join`, `Leave` and `Move` each make a new config, and they go through the controller's own Raft log, so all three controller pods agree on every config. `Query` doesn't: a committed config never changes, so any replica that has config N can answer for N without asking anyone. For "the newest config" the client asks all three and keeps the highest number. That's why the controller's log only grows when an operator (or a new group) changes something, even though every data pod polls it, and why it never needs snapshots.

**The rebalancer** decides the new owners. Each group's target is `12 / groups`; the remainder goes to the groups that already hold the most (fewest moves). Then only the surplus moves:

```go
for _, gid := range groups {                       // groups sorted: same input, same answer, on every replica
	for len(owned[gid]) > target[gid] {            // this group has too many
		last := len(owned[gid]) - 1
		pool = append(pool, owned[gid][last])      // give up its highest shard
		owned[gid] = owned[gid][:last]
	}
}
slices.Sort(pool)                                  // shards of departed groups are in the pool too
for _, gid := range groups {
	for len(owned[gid]) < target[gid] {            // this group has too few
		owned[gid] = append(owned[gid], pool[0])   // take the lowest free shard
		pool = pool[1:]
	}
}
```

The determinism matters more than it looks: the rebalancer runs inside the controller's state machine, on every replica. If it iterated a Go map (random order), replicas could compute different configs from the same log. Tests: 1 → 2 groups moves exactly 6 shards, 2 → 3 exactly 4, a leave moves only the leaver's shards, and 100 runs give the same config.

## One process = one Raft group

Each pod runs exactly one Raft node: a data pod is one replica of one group (`yad-g2-1` = group 2, node 1), a controller pod is one replica of the controller. Same binary, `--role=data|controller`. The alternative (each pod hosting several groups) uses fewer pods but puts a group ID into every Raft message, every disk path, every metric. One group per process kept the M2–M6 code untouched.

On Kubernetes that's one StatefulSet per group, all from one Helm chart with a `groups` value. OpenTofu owns that value (`yad_groups`, default 2), so "add a node" is:

```sh
make add-group   # scripts/groups.sh: tofu apply -var yad_groups=<current + 1>
```

`make up` reads the current count back from the OpenTofu state, so running it again never shrinks the cluster.

## Moving a shard without losing a write

This is the heart of the milestone. The danger: for a moment two groups might both think they own a shard (both accept writes, one is lost), or neither does, or a retried write is applied twice.

Like I'm five: the shelf has a sign "owned by librarian A". The rule is that **each librarian only changes their own sign by writing it in their own diary**, in order, and only after finishing the previous change. When A writes "shelf 4 goes to B", A stops lending from shelf 4 at once, and keeps the books in a locked box. B writes "shelf 4 is mine, books not here yet", fetches the box, writes "books arrived" in B's diary, and starts lending. Then B tells A "you can throw your copy away", and A writes that in A's diary too.

In YAD, "diary" = the group's Raft log. Every replica of a group applies the same entries in the same order, so they always agree on which shards they serve. Each shard has a status:

| Status | Meaning | Serves requests? |
|---|---|---|
| `serving` | mine, data here | yes |
| `pulling` | mine in the current config, data still at the previous owner | no |
| `handoff` | mine in the previous config, frozen, waiting for the new owner to confirm | no |
| `confirming` | data installed, serving, but the old owner hasn't deleted its copy yet | yes |
| `absent` | not mine | no |

The commands that change these all go through the log:

```go
func (state *groupState) reconfigure(next shardctrl.Config, gid int) bool {
	if next.Num != state.Current.Num+1 || !state.settled() { // one config at a time, only when nothing is mid-move
		return false
	}
	for shard := range shardctrl.NumShards {
		wasMine := state.Current.Shards[shard] == gid
		isMine := next.Shards[shard] == gid
		switch {
		case isMine && !wasMine && state.Current.Shards[shard] == 0:
			state.Status[shard] = shardServing    // first config ever: nobody had it, start empty
		case isMine && !wasMine:
			state.Status[shard] = shardPulling    // someone had it: fetch it first
		case wasMine && !isMine:
			state.Status[shard] = shardHandoff    // stop serving now, keep the data frozen
		}
	}
	state.Previous = state.Current            // remember who owned what, to know whom to pull from
	state.Current = next.Clone()
	return true
}
```

And every client operation checks ownership **when it is applied**, not when it arrives:

```go
func (server *Server) applyClientCommand(command Command) applyResult {
	result := applyResult{requestID: command.RequestID}
	shard := shardctrl.ShardOf(command.Key)
	state := &server.state
	if !state.serves(shard) {          // a reconfigure earlier in the log may have taken the shard away
		result.err = ErrWrongGroup     // not applied, and the duplicate table is not touched
		return result
	}
	key := storageKey(shard, command.Key, 0)
	...
}
```

Why at apply time: a put may arrive while the shard is still served, wait in the log behind a `reconfigure` entry, and only be applied after it. Checking at arrival would apply it to a shard the group no longer owns, and the new owner would never see it.

The **leader** of each group runs a small loop every 100 ms:

| Situation | Action |
|---|---|
| all shards settled | ask the controller for config `current + 1`; if it exists, propose `reconfigure` |
| a shard is `pulling` | `POST /internal/shards/fetch?config=N&shard=S` to the previous owner's pods; propose `install-shard` with the keys and the duplicate table |
| a shard is `confirming` | `POST /internal/shards/delete?config=N&shard=S` to the previous owner (its leader proposes `delete-shard` and waits for it to commit); then propose `shard-confirmed` |

The old owner answers a fetch only if it is **exactly at config N and the shard is in `handoff`**: then its copy is frozen, and every replica has the same frozen copy, so any replica can answer. Every command carries the config number, so a duplicate or late proposal is simply ignored when applied.

A group only moves to the next config when all its shards are settled (`serving` or `absent`). That stops a nasty case: a group that raced ahead to config N+1 would forget who owned a shard in N, and the group still pulling from it couldn't ask the right one.

### The duplicate table moves with the shard

M3 made retries exactly-once: each client sends an ID and a sequence number, and the group remembers the last sequence it applied per client. In M7 that table is **per shard**, and it travels inside `install-shard`.

Without it: client 7 writes `x=1`; the old owner applies it, but the answer is lost; the shard moves; client 7 retries with the same sequence number at the new owner, which has never seen client 7 and applies `x=1` again, on top of a later `x=2` from someone else. `TestCheckerCatchesDuplicateTableNotMoved` builds exactly that history over HTTP: with the table dropped on install, the checker says **illegal**; with the table moved (`TestRetriedWriteAcrossAMoveIsAppliedOnce`), **ok**.

### Snapshots keep a move in progress

A Raft snapshot now holds, next to the keys: the current and previous config, the 12 statuses, and the 12 duplicate tables. A pod that crashes halfway through a move (or restores from S3) comes back knowing which shards it was pulling, handing off or confirming, and the leader loop simply carries on. `TestMigrationDuringLeaderChanges` kills the leader of the old or the new group 8 times during a move; it still settles, every key is there, and the old group's copies are gone.

## Routing: any pod answers

`curl localhost:8080` lands on a random data pod. That pod:

1. hashes the key to a shard,
2. looks up the owner group in its cached config (refreshed every 250 ms, or at once after a "wrong group" answer),
3. if it is the leader of the owner group, executes locally; otherwise forwards to the owner group's leader (best guess, corrected by the `X-Leader-HTTP` hint on a 421),
4. retries for up to 2 s, but **only** on answers that prove the request was not applied: 421 (not the leader), 409 (wrong group, the target says which config it is at in `X-YAD-Config`), or "connection refused". A timeout is returned to the client as 503, because the write may have happened; the client retries with the same ID and sequence, and the duplicate table catches it.

A forwarded request (`X-YAD-Forwarded: 1`) is never forwarded again (the M4 hop guard). So the longest path is entry pod → owner leader, never a chain.

## Storage keys carry a timestamp

Each group still has one LSM store per pod. A user key is stored as:

```
uint16 shard | user key, 0x00 escaped as 0x00 0xFF | 0x00 0x01 | uint64 ^timestamp
```

| Part | Why |
|---|---|
| shard first | all keys of a shard sit in one contiguous range: fetching or deleting a shard is one `Scan(start, end)` |
| escaped user key + `0x00 0x01` | keys keep their byte order, and `a` can never be confused with `a\x00…` |
| `^timestamp` (inverted, big endian) | room for MVCC: M8 stores several versions of a key, newest first |

M7 always writes timestamp 0 (one version per key). The spec asked for the format to carry a timestamp now so M8 doesn't have to rewrite every key; M8 only has to start putting real commit timestamps there. Not the Raft index: indexes of different groups aren't comparable, and a shard moves between groups.

## Per-group S3 and metrics

- Snapshots are now under `groups/<group>/snapshots/node-<id>/…`, and the "this cluster has committed something" marker is `groups/<group>/initialised`. Without that, a brand-new group's empty pods would have found group 1's snapshot and restored **another group's data**, or seen group 1's marker and waited forever for a leader that never existed.
- Raft, request and shard metrics carry `group="<id>"` (`controller` for the controller); the snapshot upload metrics stay per pod, and the pod name says the group. New: `yad_shard_serving{group,shard}`, `yad_shards{group,status}`, `yad_shard_config_number`, `yad_shards_installed_total`, `yad_controller_config_number`.
- Dashboard: shards served per group (stacked, always 12), shards each group received, config number; "leaders in the newest term" is now per group.
- The M6 Prometheus check became per group: at most one leader per term **per group** (the controller included), counted over every group at every step.

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| The in-process linearizability test under migration sometimes did only ~120 operations in 4 s instead of 500–2000 | The router remembers each group's leader. A forward to a crashed pod failed with an error that wasn't "connection refused" (the test kills the HTTP connection), so the dead leader was never forgotten and every request for that group failed until the end | Forget the remembered leader on **any** failed forward (still only retrying when it's safe), and remember the pod that actually answered |
| The M6 negative control (`TestRemoteHistoryCatchesStaleLocalReads`) stopped catching anything: 5 × `ok` | My new router sends every read to the leader, so the deliberately broken "read your own disk" option was never used on followers any more. The checker was fine; the bug it should catch had become unreachable | The router honours the test-only option and reads locally on any replica, as before. Illegal again |
| A thought experiment, not a failure: a shard install proposed every 100 ms until it commits | If installing a big shard takes longer than one tick, the leader proposes the same multi-hundred-KB entry again and again, and the M3 file persister rewrites the whole log on every save | Each config change, install and confirmation is proposed at most once a second (`proposeOnce`); duplicates were already ignored at apply time by the config number |
| `TestE2EWipedNodeRestoresFromS3` waited forever for a snapshot | It wrote 400 keys of 1 KiB to make the one Raft group snapshot (256 KB limit). With two groups each gets half, which is under the limit, so nobody snapshots | 800 keys |
| The shards panel showed one line for two groups | 6 and 6 (or 4, 4, 4) draw exactly on top of each other | Stacked: the bands always add up to 12, and you see the split change |
| The "shards moving" panel stayed flat at 0 | A shard moves in well under a second, between two 5 s scrapes, so Prometheus never saw a shard mid-move | Plot how many shards each group has received (a counter only goes up, so a scrape can't miss it) |
| The M5 process test `TestClusterWipedNodeRestoresFromS3` timed out waiting for `yad_raft_last_applied` | It looked for the unlabelled metric name; M7 added `{group="1"}`. CI runs only the short tests, so it didn't notice | The test asks for the labelled name |
| Review finding, not a failure: one wiped controller disk plus one lagging controller replica could elect a leader that never saw the newest config | M5 closed this hole for data pods with the S3 "initialised" marker, but the controller started without S3 | The controller uses the same marker under `controller/`; an empty controller disk waits for the leader instead of voting |
| Installing one shard took 1.2–1.5 s (98–113 keys), measured from the new pods' logs | One LSM `Put` per key, and every `Put` syncs the write-ahead log: ~12 ms × 100 keys, inside the apply loop, so the group's other writes waited too (the same for deleting the old copy) | `lsm.WriteBatch`: all of a shard's keys in one WAL write and one sync. Now **13–15 ms** per shard |
| Review finding: a hung pod of the old owner stalled every shard pull | The transport always asked the group's first pod first, with a 5 s HTTP timeout, inside one 2 s deadline for the whole migration pass: pods 2 and 3 were never asked | Each pod gets at most 1 s, the transport starts at the pod that answered last time, and each shard step gets its own deadline. Test: pod 0's fetch handler never answers; the move still settles in about 3.5 s |
| Review finding: a request could take 5 s instead of the 2 s route budget | `Latest` waited for all three controller replicas (3 s timeout each); a forward to a hung leader waited for the 5 s HTTP timeout; the retry pause ignored cancellation | `Latest` returns once a majority has answered (500 ms per replica), forwards and local execution run under the route deadline, and a forward that ran out of time is a 503 (it may have been applied, so it's not retried). Tests: one hung controller replica, a hung forward target (2.35 s) |
| Review finding: a stray `POST /internal/shards/delete` was accepted (204) | The transfer endpoints had no authentication and sit on the client port | Shared token, checked in constant time; missing or wrong token is a 403 |
| Review finding: restoring a snapshot synced the disk once per key, under the state lock | Same as the shard install: one `Put` per key | The restore goes through `WriteBatch` too |
| Review finding: a plain `tofu apply` would have shrunk the cluster to 2 groups and deleted `yad-g3` with its shards | `yad_groups` defaulted to 2 | No default; `scripts/tofu.sh` reads the current count from the state |
| Review finding: a peer that always answers a little late lost its connection every 2 s | A reply that came after the caller had stopped waiting didn't count as "heard from" | Late replies count: a goroutine waits for the call and records it. Test: every reply 50 ms late for 3 s, still one connection |
| `make add-group` failed in the fresh-cluster run: `could not query provider registry … request canceled` | `scripts/groups.sh` ran `tofu init` every time, which asks the internet for the provider versions even though they're installed | Skip `init` when `infra/main` is already initialised (`make up` always did it) |
| Test-only: `parse "http://…/kv/k\b\x00": invalid control character in URL` | My helper that finds a key in a given shard built keys from raw bytes | Readable keys (`shard-key-<n>`) |
| (after M9) `TestMigrationDuringLeaderChanges` failed about 1 run in 6 to 25: the old owner stayed in "handoff" for one shard forever, while the new owner already served it | A debug line on each handoff step showed it: the old group's leader applied "delete shard 11", answered "done", and crashed before its followers learned the entry was committed. The new leader may not commit an older term's entry by counting copies (Raft's Figure 8 rule), and the idle group proposed nothing new, so the deletion never committed again. The new owner had its "done" and never asked again | In Raft, not here: a new leader appends an empty entry of its own term, and that commits everything before it. See [ch05-09](ch05-09.md), "The other half of Figure 8". 0 failures in 60 runs since |

---

## Limits (on purpose), and what's next

- **No `remove-group`.** The controller has Leave and the in-process tests move shards off a leaving group, but the cluster has no drain-and-scale-down command (it would need a "the group is empty" check and S3/disk cleanup). Each run of `TestE2EAddNodeShardsMoveLive` adds a group (3 pods); `make down && make up` goes back to two.
- **The controller doesn't snapshot.** Its log only grows with joins, leaves and moves, so that's fine for years of normal use. It does use M5's S3 marker (`controller/initialised`): a controller pod that comes back on an empty disk refuses to vote until a leader has caught it up, so one wiped disk plus one lagging replica can't elect a leader that has forgotten a committed config. The flip side: losing two controller disks at once **wedges** the controller (the two empty pods wait for a leader, and one pod alone can't become one). Recovery: delete `controller/initialised` from the bucket and the two lost pods' disks, so the fresh pods vote and the survivor leads; if the survivor had missed the newest config, or all three disks are gone, it's `make down && make up` (the README has the commands).
- **A group that is slow to hand a shard over holds up every later config** for the groups involved: groups apply configs one at a time.
- **Moving a shard copies it inside one Raft entry** (installed with one LSM batch, one disk sync). Fine at these sizes (about 100 keys, ~100 KB per shard); a big shard would want streaming in chunks.
- **The shard transfer endpoints need a shared token** (`YAD_INTERNAL_TOKEN` from `.env`, a Kubernetes Secret in the pods). Without it, a stray `POST /internal/shards/delete` during a handoff would have deleted the only copy before the new owner fetched it. The client API itself still has no authentication.
- **No cross-shard anything**: no transactions or scans across shards (cross-shard transactions are an M9+ item).
- **Next (M8): MVCC and snapshot isolation** inside a shard, using the timestamp slot in the storage key.

---

## Glossary

| Word | Meaning |
|---|---|
| Shard (partition) | One of the 12 slices of the key space; the unit that moves between groups |
| Replica group | A 3-pod Raft group that stores and serves some shards |
| Shard controller | A Raft group that stores the numbered configs: shard → group, group → pods |
| Config | One numbered, never-changing assignment of shards to groups |
| Rebalancing | Choosing new owners when groups join or leave, moving as few shards as possible |
| Handoff | The old owner's frozen copy of a shard, kept until the new owner confirms it has the data |
| Duplicate table | Per client, the last sequence number applied; makes retries exactly-once. In M7, one per shard |
| Routing | Finding the group that owns a key and sending the request to its leader |
