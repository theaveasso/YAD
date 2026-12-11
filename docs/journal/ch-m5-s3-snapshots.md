# M5 — Wipe a node's disk, it rebuilds from S3

*Milestone: M5 · Date: 2026-12-11 · DDIA ch 3 (snapshots of a log-structured store), ch 5 (setting up new followers)*

## The result

- **Every node uploads each Raft snapshot to S3** (the `yad-snapshots` bucket on Floci), from its own background goroutine. Nothing waits for the network: not the Raft lock, not the client.
- **A node that starts with an empty disk restores itself from S3**: it downloads the newest snapshot (from any node), installs it, and catches up the rest from the leader through normal Raft.
- `TestE2EWipedNodeRestoresFromS3` writes 400 keys of 1 KiB, waits for a snapshot in S3, **deletes a pod and its disk (PVC)**, and checks that the new pod restored from S3, caught up with the leader, and serves every key.

| Run (fresh cluster) | Restored from S3 at index | Leader's commit index | Wipe → caught up | Keys readable |
|---|---|---|---|---|
| 1 | 872 | 900 | 7 s | 400 / 400 |
| 2 | 1662 | 1700 | 8 s | 400 / 400 |
| 3 | 2452 | 2500 | 8 s | 400 / 400 |

- `make down` + `make up` from zero: **3 min 52 s**, then all three e2e tests (including M4's) pass; `tofu plan` says **No changes**.
- The S3 client is written by hand (standard library only, about 250 lines) and its signatures match AWS's own test vectors byte for byte.
- A Raft test shows **why a restored node must not vote right away**: without the rule below, a wiped node and a lagging node elected a leader that was missing a committed write.

---

## The four pieces

### 1. Signing requests to S3 (AWS Signature Version 4)

S3 doesn't take a password. Every request carries a **signature**: a fingerprint of the request made with the secret key, so the secret itself never travels.

Like I'm five: you and the bank share a secret word. To send a note, you write the note, then mix the note and the secret word in a blender that always gives the same smoothie for the same inputs. You send the note and the smoothie, never the word. The bank blends the note with its own copy of the word; same smoothie → it was you, and nobody changed the note.

The "note" has to be written in one exact way (the **canonical request**), or the smoothies won't match:

```go
canonicalRequest := strings.Join([]string{
	request.Method,                          // PUT
	canonicalPath(request.URL),              // /yad-snapshots/snapshots/node-1/...snap
	canonicalQuery(request.URL.RawQuery),    // query pairs, encoded the AWS way, sorted
	canonicalHeaders,                        // host:..., x-amz-content-sha256:..., x-amz-date:...
	signedHeaders,                           // host;x-amz-content-sha256;x-amz-date
	payloadHash,                             // SHA-256 of the body
}, "\n")
```

Then the key isn't the secret directly, it's the secret blended four times, with the day, the region, the service and a fixed word. A stolen derived key only works for one day, one region, one service:

```go
signingKey := hmacSHA256([]byte("AWS4"+credentials.SecretAccessKey), day)
signingKey = hmacSHA256(signingKey, region)
signingKey = hmacSHA256(signingKey, service)
signingKey = hmacSHA256(signingKey, "aws4_request")
signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))
```

**Floci doesn't check signatures.** I sent it a request signed with a wrong secret and one with no signature: both got 200. So the cluster can't tell me if my signing is right. The tests can:

| Test vector | Source |
|---|---|
| `get-vanilla`, `get-vanilla-query-order-key-case`, `post-x-www-form-urlencoded` | AWS's own SigV4 test suite (`awslabs/aws-c-auth`) |
| A PUT of a snapshot, a LIST with `prefix=snapshots%2F`, a query to sort | Captured from **curl**'s independent `--aws-sigv4`: path-style URL, port in the Host, `x-amz-content-sha256` |

And the test fake S3 (`internal/objectstore/s3fake`) signs every request again and answers 403 if the signatures differ, so a test with a wrong secret fails like real S3 would.

### 2. Where the snapshots live

```
snapshots/node-1/00000000000000002127-13.snap
          ^node   ^Raft index (20 digits)  ^term
```

- **Index padded to 20 digits** so the names sort in order.
- To restore, list `snapshots/`, read each name, pick **the highest index** (then term), from **any node**. Every node runs the same state machine on the same log, so node 2's snapshot at index 2127 is exactly what node 0 would have had at 2127. The newest one means the least catching up.

### 3. Uploading without slowing anything down

The snapshot is taken on the apply goroutine (the one that applies committed writes). Uploading there would stop applying writes for as long as S3 takes. So the apply goroutine only drops the snapshot in a slot and moves on:

```go
func (uploader *Uploader) Offer(index, term int, data []byte) {
	uploader.mu.Lock()
	uploader.pending = &Snapshot{NodeID: uploader.nodeID, Index: index, Term: term, Data: data} // replaces an older one still waiting
	uploader.mu.Unlock()
	select {
	case uploader.wake <- struct{}{}: // poke the uploader goroutine
	default:                          // it's already been poked; don't block
	}
}
```

Like I'm five: a mailbox with room for one letter. If a new letter arrives before the postman came, the old one is thrown away, because only the newest snapshot matters. If an upload fails, it's logged and counted (`yad_snapshot_uploads_total{outcome="error"}`), and **the next snapshot is the retry**.

New Go for this: `select` with a `default` branch never waits; a channel with room for one (`make(chan struct{}, 1)`) is a doorbell that rings once however many times you press it.

### 4. Restoring, safely

At startup, before Raft starts:

```go
if existing, err := persister.ReadState(); err != nil || len(existing) > 0 { return 0, err } // has a disk: normal restart
snapshot, found, err := archive.Newest(ctx, checkSnapshot) // newest readable snapshot from any node; broken ones are skipped
if err != nil { return 0, err }                            // S3 unreachable: exit, Kubernetes restarts us and we try again
if found { return snapshot.Index, raft.SeedFromSnapshot(persister, snapshot.Index, snapshot.Term, snapshot.Data) }
initialised, err := archive.Initialised(ctx)               // has this cluster ever committed anything?
if !initialised { return 0, nil }                          // brand-new cluster: start normally
return 0, raft.MarkWaitingForLeader(persister)             // empty disk, but the cluster has history: start empty AND waiting
```

`SeedFromSnapshot` writes the Raft state a node would have after installing that snapshot: log = "everything up to index N is in the snapshot", commit index N. Then the usual startup path hands the snapshot to the key-value store, exactly like after a normal restart.

My first version said "S3 unreachable or no usable snapshot → just start empty". The final review showed that reopens the trap below: a node that starts empty and *not* waiting votes straight away, with nothing on its disk to check a candidate against. So:

| Situation at startup (empty disk) | What the node does |
|---|---|
| S3 unreachable (list or download fails) | Exits with an error. Kubernetes restarts it and it tries again. Never starts without knowing |
| Newest snapshot unreadable | Tries the next newest |
| A readable snapshot | Seeds from it and waits for a leader |
| No readable snapshot, but `cluster/initialised` exists | Starts empty **and waiting**; catches up from the leader over Raft |
| No snapshot and no marker | A brand-new cluster (every first `make up`): starts normally |

`cluster/initialised` is a marker object any node writes once it has applied its first committed entry (a goroutine polls `lastApplied` and retries until the upload works).

---

## The trap: a node that forgot what it promised

Raft is safe because every node **remembers on disk** two things: who it voted for in each term, and which log entries it acknowledged. A wiped disk forgets both. The restored snapshot can be older than what the node had acknowledged.

The test `TestRestoredNodeDoesNotElectWithoutCommittedEntry` builds the bad case:

1. Three nodes: leader **L**, **W** (will be wiped), **C** (cut off, lagging).
2. Write **X**. L and W store it: 2 of 3 = committed. L tells the client "done".
3. W's disk is wiped; it restores a snapshot from *before* X.
4. L is cut off. W and C can talk.
5. Neither W nor C has X. If they elect a leader, **X is gone**, after the client was told it was saved.

Before the fix, the test failed: `node 2 is leader, expected no leader among [1 2]`.

**The fix:** a restored node starts in a waiting mode (`WaitingForLeader`, saved on disk so a crash doesn't clear it). While waiting it **grants no votes** (not even pre-votes) and **never starts an election**. It stops waiting only when a leader's message leaves it holding everything that leader had committed:

```go
func (node *Node) stopWaitingIfCaughtUp(args AppendEntriesArgs) {
	if !node.waitingForLeader || node.commitIndex < args.LeaderCommit {
		return // still missing some of what the leader has committed
	}
	node.waitingForLeader = false
	if node.votedFor == -1 {
		node.votedFor = args.LeaderID // it may have voted in this term before the wipe; this term's vote is the leader's now
	}
	node.persist()
}
```

Two details the tests pin:

| Detail | Why |
|---|---|
| The first `Success` reply isn't "caught up" | When the leader's entries all fall inside the restored snapshot, AppendEntries says `Success` right away without checking anything past it. The rule compares commit indexes instead (`TestRestoredNodeWaitsUntilCaughtUp`) |
| `votedFor = leader` on the way out | Before the wipe it may have voted for someone in this very term. Recording the leader means it can't hand out a second vote in that term |

With the fix, step 4 elects nobody; when L comes back, it leads again and X ends up on all three.

### The second trap: a stale leader and a node that says "yes" to everyone

The waiting rule stops the restored node from *voting*. It doesn't stop it from *acknowledging*. A follower acks AppendEntries from any leader whose term is at least its own, and seeding sets the term back to the snapshot's (old) term. The final review built the case (`TestStaleLeaderCannotCommitWithRestoredNode`):

1. **A** leads in term 1, commits 1..10; W snapshots at 10.
2. A is cut off from the others. **B** is elected in term 2 and commits **x** at 11 with W's ack.
3. W is wiped and restored from its term-1 snapshot.
4. B is cut off; A and W can talk. A still believes it leads term 1.
5. A sends **y** at 11; W (term 1, empty after 10) acks; A counts 2 of 3 and commits y. **Index 11 is x on B and y on A.**

The old leader doesn't need to be re-elected for this; it only needs to stay cut off from the new majority, because without anything telling it otherwise, **a cut-off leader stays leader forever**. No rule about when W stops waiting fixes that: W has nothing to compare A against.

**The fix is check-quorum** (Raft thesis §6.2, etcd's `CheckQuorum`): a leader that hasn't had a reply from a majority within one election timeout steps down.

```go
func (node *Node) hasQuorumContact(now time.Time) bool {
	reachable := 1 // itself
	for _, peerID := range node.otherPeers() {
		if now.Sub(node.lastReply[peerID]) < node.config.ElectionTimeoutMax { // any reply in this term counts, success or not
			reachable++
		}
	}
	return reachable >= node.majority()
}
```

Every tick the leader checks it; without quorum contact it becomes a follower. Then in step 4 A is already a follower, it needs W's vote to lead again, and W refuses (waiting). Nothing commits until the real majority is back. `TestLeaderStepsDownWithoutQuorum` pins the rule itself; without it the stale-leader test fails with `index 11: node 1 applied "y", another node applied "x"`.

**What's still not covered:**

- **A restore faster than one election timeout** (300 ms). If W comes back before A has noticed it lost its majority, A can still commit through W. A pod restart plus an S3 download takes seconds, so in practice A has stepped down long before, but it's a timing argument, not a proof.
- **A vote W cast before the wipe in a higher term.** W might have voted in term 5, be restored at term 2, catch up with a leader in term 3, and later vote for someone else in term 5.
- The real fix for both is for a wiped node to rejoin as a **new member** (new ID, Raft membership change), so nobody counts its old promises. YAD doesn't have membership changes yet.

---

## Kubernetes and OpenTofu

| Piece | What it does |
|---|---|
| `docker network connect kind floci` (from M4) | Floci's container joins kind's network, so pods reach it as `http://floci:4566`. Proven before any code: a curl pod did PUT, GET and LIST, all 200. On the laptop Floci still only listens on `127.0.0.1` |
| Secret `yad-s3` | The pods' S3 login. Comes from `FLOCI_*` in `.env` → `TF_VAR_snapshot_*` (in `scripts/floci-env.sh`) → sensitive OpenTofu variables → `set_sensitive` in the Helm release → a Secret → env vars `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. Never in a file in git |
| Checksum annotation | Changing the login in `.env` changes the pod template, so the pods restart with it |
| `maxRaftState` 1 MiB → 256 KiB | So a few hundred writes make every node snapshot |
| Dashboard | "Snapshot uploads to S3 (per minute)" by pod and outcome; "Restored from S3 at index" |

Deleting a PVC while its pod runs: Kubernetes only marks it for deletion until the pod is gone (`--wait=false` so kubectl doesn't hang), then the StatefulSet makes a new pod **and a new empty PVC**. The e2e test checks the PVC's UID changed, so the wipe really happened.

---

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| One curl test vector never matched | curl signs `%2B` (an encoded `+`) in a query as if it were a space; AWS's rules say `%2B` | Follow AWS's rules; dropped that one vector; a unit test pins `%2B` and `%3D` |
| My first plan for the e2e could pass with S3 doing nothing | A wiped node also recovers without S3: the leader sends it a snapshot over Raft. And reads through a follower are forwarded to the leader, so "read from the wiped pod" proves little | The test asserts `yad_snapshot_restored_index > 0` on the new pod and that its `yad_raft_last_applied` reaches the leader's commit index |
| A corrupt snapshot in S3 would crash-loop a node | After seeding, the disk isn't empty, so every restart re-applies the broken snapshot and panics | Decode it (`kvraft.CheckSnapshot`) before seeding; broken → try the next newest |
| "Start empty" when S3 failed reopened the vote trap (final review) | A node with an empty disk that isn't waiting votes at once | S3 errors stop startup; an initialised cluster's empty node starts waiting (`TestEmptyWaitingNodeDoesNotElectWithoutCommittedEntry`) |
| A stale leader committed through a restored node (final review) | Waiting stops votes, not acks; a cut-off leader never stepped down | Check-quorum (`TestStaleLeaderCannotCommitWithRestoredNode`) |
| After `docker stop floci` + `make up`, uploads failed silently (final review) | `up.sh` recreated Floci, but the new container wasn't on the kind network: `Could not resolve host: floci` | `scripts/connect-floci.sh` runs on every `make up` (ignores only "already exists"); the YAD release depends on it |
| `make down`'s destroy would ask for the new variables | `up.sh` isn't sourced by `down.sh` | The `TF_VAR_snapshot_*` exports live in `scripts/floci-env.sh`, which both source |

---

## Limits (on purpose), and what's next

- **Old snapshots are never deleted** from the bucket. `make down` wipes it; a long-lived cluster would need pruning (keep the newest few per node).
- **If the whole cluster loses its disks but the bucket survives**, every node restores and waits for a leader that never comes. Full-cluster restore from S3 is M9d.
- **Two of three disks wiped, the leader among them: the cluster stalls for good.** Both restored nodes wait and refuse votes; the survivor can't get a majority alone. This is on purpose (the survivor might lack writes the wiped nodes had acknowledged). Manual recovery, accepting that some acknowledged writes may be lost: `make down` + `make up` (or delete all three PVCs and the bucket's objects) and reload the data.
- **The two windows** above (restore faster than one election timeout; a pre-wipe vote in a higher term); the real fix is rejoining as a new member via membership changes.
- **No `AWS_SESSION_TOKEN` support**: only long-lived access keys, which is what Floci uses. Temporary AWS credentials (SSO, roles) won't work yet.
- **Object names carry no cluster identity.** Two clusters pointed at the same bucket would restore each other's snapshots. One bucket per cluster.
- **No real AWS run yet.** With an empty `--s3-endpoint` the client uses `https://s3.<region>.amazonaws.com`, and the signing matches AWS's vectors, but it has never talked to AWS.
- Each snapshot re-encodes the whole store (from M3), so upload size grows with the data, not with what changed. SSTable-level upload is a later idea.
- **Next (M6): Chaos Mesh** kills and partitions pods without warning, with the linearizability checker running against the cluster.

---

## Glossary

| Word | Meaning |
|---|---|
| S3 | Amazon's object store: a bucket of files ("objects") with names ("keys") |
| Path-style URL | `http://host/bucket/key` (instead of `http://bucket.host/key`) |
| SigV4 | AWS Signature Version 4: an HMAC fingerprint of the request made with a key derived from the secret |
| HMAC | A hash that needs a secret key; without the key you can't produce the same output |
| Canonical request | The request written in one exact, agreed form so both sides hash the same text |
| ListObjectsV2 | The S3 call that lists keys under a prefix, a page (max 1000) at a time |
| Seeding | Writing a node's starting Raft state from a snapshot instead of from its own history |
| PVC | PersistentVolumeClaim: a pod's own disk in Kubernetes |
