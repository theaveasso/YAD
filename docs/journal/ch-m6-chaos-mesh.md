# M6 — Chaos Mesh kills leaders; the checker watches the real cluster

*Milestone: M6 · Date: 2026-12-11 · DDIA ch 8 (the trouble with distributed systems), ch 9 (linearizability)*

## The result

- **Chaos Mesh runs inside the kind cluster**, installed by `make up` (OpenTofu `helm_release`). It kills YAD pods without warning, cuts one pod off from the others, and slows one pod's network, all on schedules written as YAML in `deploy/chaos/`.
- **Network faults work on Docker Desktop's WSL2 kernel.** The spec had a fallback (the app's own fault layer from M3) in case they didn't. Not needed: partition and delay both work, checked by hand before anything was built on them.
- **The linearizability checker now runs against the real cluster.** `TestE2ELinearizableUnderChaos`: 6 clients send random puts, deletes and gets to `127.0.0.1:8080` for 60 s while the schedules run and the test has Chaos Mesh kill the current leader every 20 s. Every call is recorded with its start and end time, and the checker says whether some order of those calls explains every answer.
- **The same test asks Prometheus about that minute**: at most one leader per term, terms never go down, successful requests at every step.

| Run | Operations | Writes with unknown outcome | Leader kills | Pods replaced | Term | Checker | Steps with exactly one leader in the newest term | Lowest ok rate |
|---|---|---|---|---|---|---|---|---|
| 1 | 1384 | 4 | 2 | 2 | 23 → 26 | ok | 12 / 13 | 7.4 /s |
| 2 | 1771 | 6 | 3 | 3 | 26 → 32 | ok | 13 / 13 | 10.6 /s |
| 3 | 2218 | 0 | 2 | 2 | 32 → 35 | ok | 13 / 13 | 26.4 /s |
| 4 | 1483 | 9 | 2 | 3 | 35 → 40 | ok | 12 / 14 | 4.0 /s |
| 5 (fresh `make up`) | 3691 | 0 | 3 | 2 | 1 → 6 | ok | 13 / 13 | 30.4 /s |

- `make down` + `make up` from zero: **3 min 47 s**, then all four e2e tests (M4, M5, M6) pass; `tofu plan` says **No changes**.
- Two fixes came first, because chaos would have hit them straight away: a Raft connection that hung forever on a dead peer, and request metrics that counted forwarded requests twice. The first fix had to be fixed again (it cut off big catch-up messages), and a long-standing snapshot bug showed up once the cluster held more data.

![Chaos Mesh kills the leader three times while a script sends requests](../images/chaos-leader-kills.gif)

---

## Fix 1: a dead connection that never gave up

Each node keeps one TCP connection per peer and sends every Raft message over it (`RPCTransport`). If a call came back with an **error**, the connection was thrown away and the next call dialled a fresh one. If a call **timed out**, nothing happened: the next call used the same connection again.

Like I'm five: you phone a friend, and the line goes silent. Not "busy", not "hung up", just silence. My code only hung up on "busy". On silence it kept the phone to its ear and tried talking again, forever.

Silence is exactly what a killed pod gives you. When Kubernetes kills a pod, its network disappears; nobody sends the other side a "goodbye" (TCP FIN or RST). The connection looks alive, every message waits 100 ms and times out, until the operating system gives up on the connection, which takes minutes. A restarted pod has a new IP, so this connection can never come back to life.

The first fix was one line: on a timeout, throw the connection away too. Then I worried it went too far. A follower that restarts needs a big catch-up message (hundreds of KB of entries, or a whole snapshot), which can take longer than the 100–200 ms timeout. Before, a timed-out call kept going on the connection, the follower still received it, and only the reply was ignored. "Throw the connection away on every timeout" cuts such a message off halfway, every time.

(I first blamed this for a failing restart test. A bisect with the M5 image showed the same failure, so that was something else; see "what went wrong". The change stayed because its test shows the problem is real.)

So the rule is now: **on a timeout, drop the connection only if this peer hasn't answered anything for 2 seconds.**

```go
case <-ctx.Done():                        // no answer in time
	if transport.silentTooLong(peerID) {  // nothing at all from this peer for 2 s: it's gone
		transport.forget(peerID, client)  // close it; the next call dials a new one
	}
	return ctx.Err()                      // otherwise keep it: a big message may still be arriving
case finished := <-pending.Done:
	if finished.Error != nil {
		transport.forget(peerID, client)
		return finished.Error
	}
	transport.heardFrom(peerID)           // any reply proves the peer and the connection are alive
	return nil
```

Like I'm five: if your friend is silent for a second, maybe they're reading a long letter you sent. If they're silent for two whole seconds while you keep talking, hang up and call again.

Two tests pin both sides:

| Test | Peer | Must |
|---|---|---|
| `TestRPCTransportRecoversFromSilentPeer` | accepts the first connection and never answers; answers on new ones | work again once the silence limit has passed (failed before any fix: `still timing out`) |
| `TestRPCTransportKeepsTheConnectionToASlowButAlivePeer` | takes 250 ms to answer the first call; caller waits 100 ms | keep the one connection (failed with the first fix: `the peer saw 2 connections, want 1`) |

The price: a peer that really died costs up to 2 s of timed-out messages before the reconnect. Elections don't wait for that (they go to the other peers).

## Fix 2: counting each request once

`localhost:8080` reaches a random pod. A follower forwards the request to the leader (M4). Before, **both** recorded it: the follower as `forwarded` with the whole round-trip time, the leader as `ok` with its own time. The requests-per-second panel showed forwarded traffic twice, and the latency panel mixed two different things.

**Rule now: the pod the client called records the request, once, with the time the client waited.** A pod that receives a forwarded request (it carries `X-YAD-Forwarded: 1`) doesn't record it:

```go
record := func(request *http.Request, operation string, started time.Time, outcome string) {
	if request.Header.Get(ForwardedHeader) != "" {
		return // the pod the client called records this one
	}
	latencies[operation].Observe(time.Since(started))
	requestCounts.Add(`operation="` + operation + `",outcome="` + outcome + `"`)
}
```

The follower learns the real outcome from the leader's answer (`outcomeForStatus`: 204 → `ok`, 404 → `not_found`, 503 → `timeout`, …). Three more outcomes that used to be wrong or missing:

| Situation | Before | Now |
|---|---|---|
| Leader unreachable while forwarding | `forwarded` | `forward_failed` |
| The client gave up (closed the connection) | `error` | `cancelled` (status 499) |
| PUT whose body couldn't be read | not counted at all | `bad_request`, timed from the start |

Under chaos, `cancelled` and `forward_failed` are the normal shape of failure, so they need their own lines. Four tests pinned these; all four failed first.

---

## Chaos Mesh

Like I'm five: Chaos Mesh is a gremlin you hire. You write it a job sheet ("every 25 seconds, pull the plug on one YAD pod") and it does it, inside the cluster, for real.

| Piece | What it does |
|---|---|
| **chaos-controller-manager** | Reads the job sheets (Kubernetes objects like `PodChaos`, `NetworkChaos`, `Schedule`) and decides what to break when |
| **chaos-daemon** (one per node, privileged) | Does the breaking: enters a pod's network namespace and adds `tc` / `iptables` rules, or asks the container runtime to kill a container |
| `runtime: containerd`, `socketPath: /run/containerd/containerd.sock` | kind nodes run containerd 2.3.4, not Docker; I checked the socket inside a node before setting this |
| `dashboard.create: false` | No web UI: nothing new listening, no login to manage. The experiments are YAML in git anyway |
| `controllerManager.replicaCount: 1` | The chart's default is 3; Docker has 8 GB |

The two images (chaos-mesh 118 MB, chaos-daemon 833 MB) go in `infra/main/chaos-images.txt`; `up.sh` now pulls every `*-images.txt` list and OpenTofu loads them into kind before the Helm release, same as the monitoring images.

### Do network faults work on WSL2?

They need the kernel to support traffic shaping (`sch_netem`) and IP sets (`ip_set`, `xt_set`). Docker Desktop's kernel (6.6.87.2-microsoft-standard-WSL2) has all three as modules. That's encouraging, not proof, so I tried each fault by hand:

| Experiment | Measured | Works? |
|---|---|---|
| `NetworkChaos` partition of `yad-1` | from `yad-0`: `wget yad-1.yad` timed out, `wget yad-2.yad` fine; requests from the laptop still answered | yes |
| `NetworkChaos` delay 100 ms on `yad-1` | 10 requests `yad-0` → `yad-1`: 173 ms before, 2218 ms during | yes |
| `PodChaos` pod-kill of the leader | new pod UID, term 13 → 14, a new leader | yes |

### The experiments (`deploy/chaos/`)

| File | Job |
|---|---|
| `pod-kill.yaml` | Every 25 s, kill one random YAD pod, no grace period |
| `network-partition.yaml` | Every 20 s, cut one random pod off from the other two, for 8 s |
| `network-delay.yaml` | Every 40 s, add 20 ms ± 10 ms to one pod's traffic, for 10 s |

Every selector is `namespace: default` + `app.kubernetes.io/name: yad`, so a random kill can never hit Prometheus or Grafana. Network faults only cut **YAD-to-YAD** traffic: the laptop and Prometheus still reach every pod, so the dashboard keeps seeing the cluster it's judging.

Why these numbers: a pod is back within about a second after a kill, so killing one every 25 s keeps a majority most of the time. The delay stays well under the 100 ms Raft message timeout; a 100 ms delay would only test that the timeout fires.

**Killing the leader.** Chaos Mesh picks pods by labels, and "is the Raft leader" isn't a label. So `make chaos-kill-leader` (and the e2e test) asks each pod's `/status` who leads, then applies a one-off `PodChaos` that names that pod:

```yaml
spec:
  action: pod-kill
  mode: all
  gracePeriod: 0           # no SIGTERM first: the process just stops
  selector:
    pods:
      default: [yad-2]     # the pod that said "leader": true
```

`make chaos-start` applies the folder; `make chaos-stop` deletes every object labelled `app.kubernetes.io/part-of=yad-chaos` (the schedules' own runs are deleted with them).

---

## The checker against the real cluster

M3 built the checker (DDIA ch 9: **linearizable** = the system behaves as if there were one copy of the data and every operation happened at one instant between its start and its end). Until now it only ran against an in-memory cluster. Two pieces moved into `internal/linearizability` so the e2e test and the unit tests share them:

- `Recorder`: one clock for all clients, a list of operations (start time, end time, input, output).
- `RunKVWorkload`: a loop of random puts (40 %), deletes (10 %) and gets (50 %) against anything with `Get`/`Put`/`Delete`.

### The hard part: a write that timed out

Like I'm five: you post a letter and never hear back. Did it arrive? Maybe. Maybe tomorrow. Counting it as "lost" would be wrong (it may still arrive), and counting it as "arrived now" would be wrong too.

So a write that ended in an error is recorded with **end time = infinity** (`UnknownReturn`): "it may have happened at any moment after it started, or never". The checker is free to place it anywhere after its start, or nowhere. A failed **read** changed nothing and told us nothing, so it's simply left out.

```go
case roll < 4:
	operation.Input = KVInput{Operation: "put", Key: key, Value: value}
	operation.Return = writeReturn(recorder, client.Put([]byte(key), []byte(value))) // error → UnknownReturn
	recorder.Add(operation)
...
default:
	value, err := client.Get([]byte(key))
	if err == nil || errors.Is(err, kv.ErrNotFound) { // a real answer, "not found" included
		operation.Output = KVOutput{Value: string(value), Found: err == nil}
		operation.Return = recorder.Now()
		recorder.Add(operation)
	} // any other error: dropped
```

### One client ID per goroutine

`RemoteStore` retries a request with the **same** client ID and sequence number, and the leader skips a write whose sequence number it has already applied (`Sequence <= lastSequence[client]`). That's how a retry doesn't write twice. It also means **two goroutines must never share a `RemoteStore`**: if sequence 6 got applied before 5, then 5 would look like an old retry, be skipped, and still be reported as success. So each of the 6 clients has its own.

### Proving the test can fail

A checker that always says "ok" proves nothing. Two tests guard it, both in CI (no build tag):

| Test | What it shows |
|---|---|
| `TestRemoteClientsAreLinearizableUnderPartitions` | 4 HTTP clients against an in-process 3-node cluster while random nodes are cut off: **ok** (1141 operations) |
| `TestRemoteHistoryCatchesStaleLocalReads` | Same, but nodes answer reads from their own store without asking Raft (a deliberately broken server): **illegal** on the first try |

And the e2e test fails if chaos did too little: fewer than 2 leader kills, no pod really replaced, fewer than 2 partitions actually injected (a `NetworkChaos` partition whose status shows `Apply: Succeeded`; an object existing proves nothing), no rise in the term, or fewer than 500 operations.

---

## Is the dashboard telling the truth?

The test asks Prometheus (`/api/v1/query_range`, 5 s steps) about the chaos minute:

| Check | Why |
|---|---|
| At each step, no two processes lead the **same term** | Raft's promise is "at most one leader per term". Two leaders in different terms can exist for a moment (the old one hasn't heard yet) |
| Never two steps in a row with more than one leader shown | A killed leader's last sample can linger for one step |
| Each pod's term never goes down | Terms only move forward, even across a restart (the term is on disk) |
| Successful requests in every 30 s window | The cluster kept serving |
| Data at every step, and exactly one leader in the newest term at ≥ 60 % of steps | No data must fail, not pass (see "what went wrong") |

New panel: **"Leaders in the newest term (should be 1)"**:

```
count((yad_raft_is_leader == 1) and on (pod, instance) (yad_raft_term == scalar(max(yad_raft_term)))) or vector(0)
```

Read it inside out: the highest term any pod reports; the processes whose term is that; of those, the ones that say they lead; count them (0 if none).

---

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| The first e2e run reported **"yad-0 and yad-2 both lead term 15"** | Not Raft. My query used `max by (pod)`, which merged the killed `yad-0` (last sample: leader, term 14) with the new `yad-0` (follower, term 15) into "leader, term 15". A replaced pod has a new IP, so Prometheus sees a new `instance` | Pair `is_leader` and `term` per scrape target (`pod`, `instance`), in the test and in the panel |
| The second run's history was **illegal**, on 14 keys | Not Raft either. The keys `key0..key29` still held values from the first run; the checker assumes every key starts empty | `KVWorkload.KeyPrefix`, a new one per run (`chaos-<nanoseconds>-`) |
| `TestE2ERestartAll` kept failing after the snapshot fix: one read in 50 timed out after a rolling restart | I first blamed my transport change and "fixed" it (the 2 s rule above). Still failing. Then I built the **M5 image** and ran it on the same cluster: same failure, so not M6 code. A probe that read one key every 300 ms during a rolling restart, printing each pod's commit and applied index, showed a restarted node's `last_applied` **frozen for 10–20 s** while its commit index moved on. An old bug from M3: restoring a snapshot (which every restart does) deleted every key and wrote every key again, and the LSM store syncs its log to disk on every write. Thousands of keys after many test runs = thousands of disk syncs before the node applies anything | `restoreSnapshot` writes only the difference: keys whose value changed, keys that are new, deletes for keys that are gone (`TestRestoreSnapshotWritesOnlyTheDifference`: 3 writes instead of 8). After a restart the store already matches, so almost nothing is written. The same probe: no stall. A brand-new cluster never showed it because it holds few keys |
| After many test runs, `TestE2ERestartAll` failed ("timed out waiting for commit") and a chaos run had 30 s without one successful request. Looking for why: `yad-1` had uploaded **1864 snapshots in two minutes**; the others 1–2 | An old bug from M3. A node that restarts gets a long batch of entries from the leader before it has applied them. It applies one, sees "Raft state ≥ limit", snapshots, but a snapshot only cuts the log up to what's applied, so the state is still over the limit, and it snapshots again after the next entry. Each snapshot encodes the whole store (460 KB by then), writes it to disk and uploads it, which slows applying, which lets the unapplied tail grow | `snapshotDue`: snapshot only when the state is over the limit **and** has grown by half the limit since the last snapshot (`TestSnapshotDue`). After it: at most 2 uploads per pod per minute over the next 15 minutes of tests. (It wasn't what failed the restart test; see the next row) |
| On a brand-new cluster the dashboard check **passed while seeing almost nothing**: "exactly one leader" at 2 of 13 steps, no error | Prometheus hadn't started scraping YAD yet. My checks only looked at the samples that existed, so no data meant nothing to fail | The test waits until Prometheus has all 3 pods before starting chaos, and fails if any step has no data or fewer than 60 % of steps show exactly one leader. Re-run over that same empty minute: `YAD data for only 3 of 12 steps` |
| Each new connection to `localhost:8080` cost about 200 ms extra (curl: 250 ms vs 45 ms per PUT) | On Windows, `localhost` tries IPv6 `::1` first; kind only maps `127.0.0.1`, so a new connection waits for the IPv6 attempt to fail. `RemoteStore` reuses connections, so the e2e test barely noticed | The e2e tests use `127.0.0.1:8080` |
| The first GIF showed **no leader for ~15 s** | A leader kill landed inside an 8 s partition of another pod: 2 of 3 pods unusable, no majority. That's Raft doing its job (refuse rather than risk two answers). A follower kill followed by a leader kill, without a partition, elected a new leader within about a second (polled every 200 ms from inside a pod) | Nothing to fix. The recording kills the leader outside the partition windows so it shows the common case; the e2e test doesn't avoid the overlap |
| A request takes about 40 ms, even from inside the leader's pod (200 GETs in 8 s; `/status` 200 times in under 1 s) | Not the network (from the laptop it's about 45 ms). Most likely the cost of one Raft round: wait for the next 10 ms tick, write the Raft state to disk on the leader and a follower, apply. Not profiled yet | Not fixed in M6; it limits how many operations the test sends. Batching proposals is a later idea |

---

## Limits (on purpose), and what's next

- **Overlapping faults stop the cluster for a while.** A kill and a partition of two different pods at the same time leave no majority; requests fail (`not_leader`, `timeout`) until one comes back. Correct, but visible on the dashboard.
- **The leader kill isn't Chaos Mesh's own schedule**: a script or the test finds the leader and applies a `PodChaos` naming it. Chaos Mesh can't select by Raft role.
- **The client is never cut off**: network faults are YAD-to-YAD only. A partition between the client and a pod looks like a pod kill to the client (timeouts), and the history already models those.
- **A client can hide its requests from the metrics** by sending `X-YAD-Forwarded: 1` itself: the pod then assumes another pod already counted it. Only pods should set that header; nothing checks it.
- **No clock faults** (`TimeChaos`). Raft doesn't trust clocks for safety (only for timeouts), but leases (M9b) will, and that's when clock skew needs testing.
- **The checker runs once, at the end.** 60 s of history (about 1500–2200 operations on 30 keys) checks in milliseconds; much longer or hotter runs would need more keys to keep the search small.
- The latency histogram's top bucket is 1 s, so the dashboard's p99 shows "1 s" for anything slower (timeouts are 2–5 s).
- **About 40 ms per request**, inside the cluster too: every write and read goes through one Raft round. Not profiled, no batching yet.
- **Next (M7): partitioning.** Several Raft groups, each owning a range of keys.

---

## Glossary

| Word | Meaning |
|---|---|
| Chaos Mesh | A Kubernetes add-on that injects failures (pod kills, network faults, clock skew) on a schedule |
| `PodChaos` / `NetworkChaos` / `Schedule` | Chaos Mesh's objects: one fault, one network fault, a fault repeated on a timer |
| netem | Linux traffic shaping that adds delay, loss or reordering to a network interface |
| ipset | A kernel list of addresses that one firewall rule can match all at once (how a partition drops traffic from a set of pods) |
| Linearizable | Behaves as if there were one copy of the data and each operation took effect at one instant between its start and its end |
| History | Every operation's start time, end time, input and output, as the clients saw them |
| Unknown outcome | A write that failed or timed out: it may or may not have happened; the checker may place it anywhere after its start |
| Check-quorum | A Raft leader that hasn't heard from a majority within an election timeout steps down (M5) |
| `instance` (Prometheus) | The address a sample was scraped from; a restarted pod gets a new one |
