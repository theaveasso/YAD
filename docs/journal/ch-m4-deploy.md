# M4 — From `docker compose` to Kubernetes, built from code

*Milestone: M4 · Date: 2026-12-11*

## The result

- **`make up` builds everything from code**: a local AWS (Floci) for S3, a Kubernetes cluster (kind: 1 control plane + 2 workers), Prometheus and Grafana, and YAD as a 3-pod StatefulSet with its own disk per pod.
- **Deleting the leader pod loses nothing.** `TestE2ELeaderPodDeleted` writes 100 keys, deletes the leader pod, writes 100 more **while it's gone**, then reads all of them back.

| Run | What happened | Writes acknowledged | Readable afterwards |
|---|---|---|---|
| 1 | `yad-2` (term 1) deleted → `yad-1` leads in term 2 | 200 / 200 | 200 / 200 |
| 2 | `yad-2` (term 3) deleted → `yad-0` leads in term 4 | 200 / 200 | 200 / 200 |
| 3 | `yad-2` (term 5) deleted → `yad-0` leads in term 6 | 200 / 200 | 200 / 200 |

- `TestE2ERestartAll`: rolling restart of all 3 pods, all 50 keys still there (3 runs out of 3).
- `tofu plan` after `make up` says **No changes**; `make down` + `make up` from zero works, in **3 min 17 s** once the images are cached (it was 15–17 min and sometimes timed out).
- A Grafana dashboard "YAD" shows term per pod, who leads, commit index, requests per second and p50/p99 latency.

---

## The three pieces I wrote

### 1. "Which node am I?" from the pod's name

Kubernetes names StatefulSet pods `yad-0`, `yad-1`, `yad-2`, and they keep that name (and their disk) when they're recreated. So a pod can work out its node ID from its own hostname: the number after the last dash.

```go
dash := strings.LastIndex(hostname, "-")
id, err := strconv.Atoi(hostname[dash+1:])
```

New Go for me: `strings.LastIndex` gives a position (or -1), `hostname[start:]` cuts from there to the end, `strconv.Atoi` turns text into a number and returns an error if it can't. The `(answer, error)` + `if err != nil` pattern is everywhere in Go.

### 2. Followers forward to the leader

From my laptop, `localhost:8080` reaches **a random pod**. Before, a follower answered "421, go to `yad-1.yad:8000`", an address that only exists inside the cluster. Now the follower walks the request over itself and brings the answer back.

| Detail | Why |
|---|---|
| Stamp the forwarded request (`X-YAD-Forwarded: 1`) and never forward a stamped one | Two followers that disagree about who leads would otherwise pass a request back and forth forever |
| Copy `X-Client-Id` and `X-Sequence` | They're how the leader recognises a retried write. Without them a retry is applied twice |
| Leader unreachable → 503 | The client retries somewhere else |

The test caught a real bug in my first version: I copy-pasted the header line and wrote the sequence number into the **client ID** header. The leader then saw "client 1, request 0", decided it had already applied it, and silently dropped the write. One word, writes vanishing with no error. That's what `TestForwardKeepsClientHeaders` is for.

### 3. `/metrics` by hand

Prometheus reads plain text. No library (the project is standard library only), so I wrote the format myself. Gauges are one line (`yad_raft_term 3`). The interesting one is the latency **histogram**:

- It's a row of jars: "≤ 1 ms", "≤ 5 ms", … "≤ 1 s", "+Inf".
- The jars are **cumulative**: a 3 ms request goes into *every* jar from "≤ 5 ms" up, not just the first. So the loop has no `break`.
- That's what lets Prometheus answer "which jar holds 99% of the requests?" (p99) by looking at running totals.

**Later: what's going on inside (added after M9).** The first metrics only answered "how slow are requests?". When something is slow you also want to know *where*, so `/metrics` now shows the two layers underneath each group:

| Metric | Question it answers |
|---|---|
| `yad_raft_log_entries` | How many entries since the last snapshot? Growing without stopping means snapshots aren't happening. |
| `yad_raft_snapshot_index`, `yad_raft_state_bytes` | Where the last snapshot ends; how big Raft's state file is. |
| `yad_raft_persists_total`, `yad_raft_persist_seconds_total` | Counters, so `rate(seconds) ÷ rate(persists)` = average time to write Raft's state per write. This is the disk cost every write pays. |
| `yad_lsm_memtable_bytes` | How full the in-memory table is before the next flush. |
| `yad_lsm_tables`, `yad_lsm_table_bytes` | How many SSTable files and how big. Many small tables means compaction is falling behind. |
| `yad_lsm_flushes_total`, `yad_lsm_compactions_total` | How often the engine writes and merges files. |

The Grafana dashboard got six panels for them: apply lag, log entries since the snapshot, state write time per write, SSTables and their size, memtable size, and flushes and compactions per minute. `TestMetricsCoverRaftAndStorage` starts a real in-process cluster and checks that the names show up.

---

## What Kubernetes needed (and why)

| Piece | Like I'm five |
|---|---|
| **StatefulSet** | "Keep 3 pods called yad-0..2. If one dies, make a new one with the **same name and the same disk**." Exactly what Raft wants: a node that comes back with its log. |
| **PersistentVolumeClaim** | Each pod's own disk; it outlives the pod. |
| **Headless Service** | Gives each pod a stable DNS name (`yad-1.yad`) so the nodes can find each other. |
| `publishNotReadyAddresses: true` | Pods only become "ready" once they can talk to each other, but they can only talk once their names exist. Without this, the three pods wait for each other forever. |
| `podManagementPolicy: Parallel` | Start all 3 at once instead of one by one (the default would wait for yad-0 to be "ready" before starting yad-1, which needs a leader, which needs 2 nodes). |
| **NodePort + kind port mappings** | `localhost:8080` → any YAD pod, `:3000` → Grafana, `:9090` → Prometheus. |
| **ServiceMonitor** | Tells Prometheus "scrape `/metrics` on these pods every 5 s". |

## The two-stage OpenTofu bootstrap

OpenTofu keeps a **state file**: its memory of what it built. I want that in S3 (on Floci), but the S3 bucket is itself something OpenTofu has to create. Chicken and egg, so two stages:

1. `infra/bootstrap` (state kept locally) creates the bucket `yad-tofu-state`.
2. `infra/main` (state in that bucket) builds the cluster, the monitoring and YAD.

---

## What went wrong on the way

| Problem | Cause | Fix |
|---|---|---|
| `make up` failed in PowerShell: `execvpe(/bin/bash) failed` | Windows has a `bash.exe` that belongs to WSL, and PowerShell finds it first | The Makefile uses Git Bash on Windows |
| The cluster's kubeconfig (admin certificate + key) was pushed to GitHub | The kind provider writes it next to the `.tf` files and `.gitignore` didn't cover it | Ignored it, rewrote the 3 commits and force-pushed, then rebuilt the cluster so the leaked key no longer works |
| Dummy `access_key = "test"` in three `.tf` files | Copied from Floci's examples | No credentials in code any more: OpenTofu uses the normal AWS login chain; Floci's dummy login lives only in `scripts/floci-env.sh`, which also clears any real AWS login so real keys are never sent to the emulator. Real AWS = init without `floci.s3.tfbackend` |
| Installing Prometheus/Grafana timed out | Images downloaded at ~230 KB/s (Prometheus: 116 MB in 8.5 min), and every new kind cluster downloads them again | The images are downloaded once into the laptop's Docker (10 min, one time) and copied into each new cluster. Rebuild from zero: **15+ min → 3 min 17 s**; monitoring installs in 55 s |
| `kind load` failed: `content digest … not found` | Docker Desktop keeps images as multi-platform lists but only has the amd64 parts; kind tries to import every platform | Export only this machine's platform (`docker save --platform`), then `kind load image-archive`. One image (kube-state-metrics, 20 MB) still won't export, so preloading is best effort: it warns and lets the cluster download that one |
| Grafana showed a new leader ~30 s after I deleted the old one | YAD failed over in **0.46 s** and Prometheus recorded it in 6 s, but the monitoring stack tells Grafana data comes every 30 s, so it drew 30-second blocks | Dashboard panels use 5 s steps |
| A key like `a%3Fb` sent to a follower was stored as `a` (found by the final review) | `forwardToLeader` built the leader's URL from `request.URL.Path`, which is already **decoded**: `a%3Fb` became `a?b`, i.e. key `a` plus a query string. `%23` (`#`) was cut off, `%2F` (`/`) gave 404 | Use `request.URL.RequestURI()`, which keeps the encoding. `TestForwardKeepsEscapedKeys` |
| Floci's data wasn't on its volume on Windows | Git Bash rewrote `/floci-data` into `C:/Program Files/Git/floci-data` before Docker saw it | `MSYS_NO_PATHCONV=1` on that `docker run` |
| A fresh Windows clone would break `make up` | Git turns LF into CRLF on Windows, and `read` keeps the `\r` in image names | `.gitattributes` keeps scripts, `.tf` and the image list in LF |
| Floci, YAD, Grafana and Prometheus listened on every network interface | Docker's default port binding is `0.0.0.0` | Bound to `127.0.0.1`; on shared Wi-Fi nobody else can read the OpenTofu state |
| The Grafana password changed on every rebuild | It was a `random_password` in OpenTofu's state, and `make down` deletes the state | All infra credentials now come from a git-ignored `.env` (template: `.env.example`), read line by line without executing it. A checksum of the password is a Grafana pod annotation, so changing it in `.env` restarts Grafana with the new one |
| "cannot re-use a name that is still in use" | The interrupted install existed on the cluster but not in OpenTofu's state | `tofu import` instead of reinstalling (nothing downloaded again) |
| Grafana rejected the right password | Grafana saves the admin password in its own database on first start and ignores later changes; and Windows `make` printed `ECHO is off.` right after it | Restart Grafana once. Later: the password moved to `.env` (see below) |

---

## Limits (on purpose), and what's next

- **The image list for preloading is hand-maintained** (`infra/main/monitoring-images.txt`). A stale list only makes installs slower, never broken.
- **No real AWS yet.** The code is ready for it (no Floci in the `.tf` files), but it's never been applied there.
- **A node that vanishes without closing its connections** (crash, network cut) leaves a dead cached RPC connection that only times out; M6's Chaos Mesh kills will exercise this, so the fix lands there.
- **Grafana keeps no data across restarts** (emptyDir); dashboards come from code, so nothing is lost.
- **Next (M5): S3 snapshots.** Pods can already reach `http://floci:4566/yad-snapshots` from inside the cluster. Wipe a node's disk and have it rebuild from the latest snapshot in S3.

---

## Glossary

| Word | Meaning |
|---|---|
| kind | Kubernetes in Docker: each Kubernetes "machine" is a container on my laptop |
| Pod | One running copy of a program (here: one YAD node) |
| StatefulSet | Pods with stable names and their own disks |
| PVC (PersistentVolumeClaim) | A disk that belongs to one pod and outlives it |
| Headless Service | Stable DNS names for each pod, no load balancing |
| NodePort | A port on every cluster machine that leads to a service |
| Helm chart | A package of Kubernetes files with settings (values) |
| OpenTofu state | OpenTofu's memory of what it built; stored in S3 on Floci |
| Floci | A local AWS emulator (S3 on `localhost:4566`) |
| Prometheus text format | `name{labels} value` lines that Prometheus scrapes |
| Cumulative histogram | Each bucket counts everything at or below its limit |
| p99 | The latency that 99% of requests are faster than |
