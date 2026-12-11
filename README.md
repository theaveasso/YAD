# YAD

A distributed key-value store in Go, built from scratch while reading
*Designing Data-Intensive Applications*: an LSM-tree storage engine, Raft
replication with no consensus library, a linearizability checker, and a
Kubernetes deployment built from code. Standard library only.

| Milestone | What it added |
|---|---|
| M0–M1 | In-memory store and CLI; LSM engine (WAL, memtable, SSTables, compaction, crash recovery) |
| M2 | Raft: elections and log replication, 3 nodes |
| M3 | Durable Raft state, snapshots, exactly-once retries, a linearizability checker under partitions and crashes; pre-vote |
| M4 | kind + OpenTofu + Floci, a StatefulSet, Prometheus/Grafana, followers forward to the leader |
| M5 | Snapshots uploaded to S3 (hand-written SigV4 client); a node whose disk is wiped restores from S3 and catches up |
| M6 | Chaos Mesh kills, partitions and slows pods while a recording client checks every answer for linearizability |
| M7 | 12 hash shards over several Raft groups; a shard controller; `make add-group` moves shards to a new group live |
| M8 | MVCC versions and single-shard transactions: snapshot isolation with first-committer-wins, an optional serializable check, a write-skew demo |
| M9a | A change stream (CDC): every committed write is an event in a gap-free, per-shard feed that consumers follow and resync from a snapshot |
| M9b | Linearizable reads without a log entry: ReadIndex, leader leases with an explicit clock-drift bound, and follower reads |
| M9c | Range scans in transactions; `serializable` catches phantoms; a serializability checker |
| M9d | Consistent backups of the whole cluster to S3, and a full restore when every disk (every group and the controller) is gone |

Design: [`docs/superpowers/specs/2026-12-09-yad-design.md`](docs/superpowers/specs/2026-12-09-yad-design.md) ·
Journal: [`docs/journal/`](docs/journal/)

## Tests

```sh
go test -race -short ./...
```

## Run three nodes locally (Docker)

```sh
docker compose up -d --build
curl -X PUT localhost:8000/kv/color -d blue
curl localhost:8000/kv/color
curl localhost:8001/status
```

## Run it on Kubernetes

Needs Docker Desktop, [kind](https://kind.sigs.k8s.io/), [OpenTofu](https://opentofu.org/),
`kubectl`, `make`, and bash (on Windows: Git Bash; `make` finds it).

```sh
cp .env.example .env   # then set GRAFANA_ADMIN_PASSWORD (12+ characters)
make up
```

This starts [Floci](https://github.com/floci-io/floci) (a local AWS emulator) for
S3, then applies two OpenTofu stages:

1. `infra/bootstrap` creates the bucket that holds OpenTofu's own state.
2. `infra/main` creates a kind cluster (1 control plane, 2 workers), installs
   `kube-prometheus-stack`, and installs YAD's Helm chart (`deploy/helm/yad`):
   two replica groups (`yad-g1-0..2`, `yad-g2-0..2`) and the shard controller
   (`yad-ctrl-0..2`), each a 3-pod StatefulSet with a disk per pod.

| What | Where |
|---|---|
| YAD (any data pod; it forwards to the leader of the key's group) | `curl -X PUT localhost:8080/kv/color -d blue` |
| Grafana, dashboard "YAD" | http://localhost:3000, user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env` |
| Prometheus | http://localhost:9090 |
| Pods | `kubectl --context kind-yad get pods` |

Try deleting the leader while watching the dashboard:

![Deleting the leader pod: yad-2 takes over within one 5 s step and requests keep flowing](docs/images/leader-failover.gif)

```sh
kubectl --context kind-yad delete pod yad-g1-0
```

End-to-end tests against the running cluster:

```sh
go test -tags e2e -count=1 -v -timeout 30m ./deploy/e2e
make chaos-stop   # only if a run was aborted (timeout, Ctrl-C) and left chaos running
```

`make down` deletes the cluster and Floci's data.

### Chaos

`make up` also installs [Chaos Mesh](https://chaos-mesh.org/) (chart 2.8.9, no
dashboard). The experiments are YAML in [`deploy/chaos/`](deploy/chaos/) and
only touch YAD pods:

| Experiment | What it does |
|---|---|
| `pod-kill.yaml` | Every 25 s, kill one random YAD pod (no grace period) |
| `network-partition.yaml` | Every 20 s, cut one random pod off from the other YAD pods for 8 s |
| `network-delay.yaml` | Every 40 s, add 20 ms ± 10 ms to one pod's traffic for 10 s |

```sh
make chaos-start        # apply the schedules
make chaos-kill-leader  # find a random group's leader and have Chaos Mesh kill it
make chaos-stop         # remove every experiment
```

![Chaos Mesh kills the leader three times: one leader per term, terms only go up, requests keep flowing](docs/images/chaos-leader-kills.gif)

`TestE2ELinearizableUnderChaos` runs 6 clients against `127.0.0.1:8080` for 60 s
with the schedules on and a leader killed every 20 s (at 10 s, 30 s, 50 s, between the partitions; each time the next group's, the controller included), records every call with
its start and end time, and runs the linearizability checker on the history. A
write that timed out counts as "may have happened, at any time after it
started", not as a failure. The same test asks Prometheus about that minute:
one leader per term in every group, terms never go down, successful requests at every step.

Request metrics count each client request once, on the pod the client called
(a forwarded request is not counted again by the leader); outcomes are `ok`,
`not_found`, `bad_request`, `not_leader`, `timeout`, `forward_failed`,
`cancelled` and `error`.

### Snapshots in S3

Every node uploads each Raft snapshot it takes to the `yad-snapshots` bucket on
Floci (`groups/<group>/snapshots/node-<id>/<index>-<term>.snap`). A node that
starts with an empty disk downloads the newest snapshot of its own group, installs
it, and catches up from the leader. Until it has caught up it neither votes nor starts elections.

Wipe a node's disk and watch it come back:

```sh
kubectl --context kind-yad delete pvc data-yad-g1-1 --wait=false
kubectl --context kind-yad delete pod yad-g1-1
kubectl --context kind-yad logs yad-g1-1 | grep restore
```

| Server flag | Meaning |
|---|---|
| `--s3-bucket` | Bucket for snapshots; empty (the default) turns upload and restore off |
| `--s3-endpoint` | e.g. `http://floci:4566`; empty means AWS for `--s3-region` |
| `--s3-region` | Default `us-east-1` |

Startup with an empty disk: S3 unreachable → the node exits and Kubernetes
retries; no readable snapshot but the cluster has committed before (marker
`groups/<group>/initialised`) → it starts empty and waits for the leader; nothing in the
bucket → a new cluster, normal start. A leader that loses contact with a majority
steps down (check-quorum).

**Known stall:** if two of the three disks are wiped and the leader was one of
them, both restored nodes wait and the survivor can't win alone, so there is no
leader. Recovery (acknowledged writes may be lost): `make down`, `make up`, reload.

The login comes from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`; on Kubernetes
these are a Secret made from `FLOCI_*` in `.env`. Metrics:
`yad_snapshot_uploads_total{outcome}` and `yad_snapshot_restored_index`, both on
the Grafana dashboard.

### Shards and replica groups

The key space is hashed into 12 shards (`FNV-1a(key) mod 12`; a key with a `{tag}` hashes only the tag, so `{t}a` and `{t}b` share a shard). Each replica group
is its own Raft group and serves the shards the **shard controller** gives it.
The controller is a 3-pod Raft group too; it keeps numbered configurations
(config N: shard → group, group → its pods) and moves as few shards as possible
when a group joins or leaves.

```sh
make add-group     # adds ONE group per run (yad-g3-0..2, then yad-g4-...); its leader joins the controller, shards move to it live
curl localhost:8080/status                         # this pod's group, config number, shards it serves
kubectl --context kind-yad exec yad-ctrl-0 -- wget -qO- localhost:8000/ctrl/query   # newest config
```

![make add-group under load: a third group joins, the split goes from 6/6 to 4/4/4, requests keep flowing](docs/images/shards-move.gif)

| Step | What happens |
|---|---|
| New group starts | its leader sees it has never applied a config and isn't in the newest one, and calls Join |
| Controller | writes config N+1 through its own log: each group keeps `12 / groups` shards, only the surplus moves |
| Every group | applies configs one at a time, **through its own Raft log**, only once its shards from the previous config have settled |
| Gaining group | pulls each new shard (its keys **and** its duplicate table) from the previous owner, installs it with a log entry, starts serving |
| Losing group | stops serving the shard at once, keeps a frozen copy until the new owner confirms, then deletes it (another log entry) |
| A request for a key | any data pod finds the owner in its cached config and forwards to that group's leader; a group that doesn't serve the shard answers 409 and the pod re-routes |

`TestE2EAddNodeShardsMoveLive` runs the M6 workload (6 recording clients) through
`127.0.0.1:8080`, runs `make add-group` after 15 s, waits until every group serves
exactly the shards of the newest config, then checks the history for
linearizability, reads every acknowledged write back, and asks the new group's
leader directly (no forwarding) for the keys it now owns.

| Server flag | Meaning |
|---|---|
| `--role` | `data` (default) or `controller` |
| `--group` | replica group ID of a data node (default 1) |
| `--controller` | HTTP addresses of the controller pods; empty = one group owns every shard (local mode, `docker compose`) |

Raft, request and shard metrics carry a `group` label (`controller` for the controller; the per-pod snapshot upload metrics don't):
`yad_shard_serving{group,shard}`, `yad_shards{group,status}`,
`yad_shard_config_number`, `yad_shards_installed_total`, and
`yad_controller_config_number`. There is no `remove-group`: each e2e run adds a
group (3 pods), so after a few runs `make down && make up` goes back to two.
The controller keeps no snapshots; it uses S3 only for its "has committed" marker
(`controller/initialised`), so an empty controller disk waits for the leader
instead of voting, like a data node.

The group count lives in the OpenTofu state (`yad_groups`, no default).
`scripts/tofu.sh` reads it from there, so a plain `bash scripts/tofu.sh apply`
keeps every group; lowering it by hand would delete groups that still own shards.

Groups move shards to each other over `/internal/shards/*`, which refuses any
request without the shared token `YAD_INTERNAL_TOKEN` (from `.env`, handed to the
pods as a Kubernetes Secret).

**If two controller disks are lost at once.** The two empty controller pods
see the marker and refuse to vote until a leader has caught them up, and one pod
alone can't be a leader, so the controller stops (data groups keep serving the
shards they have; only `make add-group` stalls). To recover from the surviving disk:

```sh
source scripts/floci-env.sh
aws --endpoint-url http://localhost:4566 s3 rm s3://yad-snapshots/controller/initialised
kubectl --context kind-yad delete pvc data-yad-ctrl-<a> data-yad-ctrl-<b>   # the two lost ones
kubectl --context kind-yad delete pod yad-ctrl-<a> yad-ctrl-<b>
```

The fresh pods vote again, the surviving pod (it has the longest log) becomes
leader and copies every config to them, and the marker is written again.
Before the next `make add-group`, check that `/ctrl/query` on a controller pod
returns a config number at least as high as every group's `configNum` in
`/status`; if it is lower (the survivor had missed the newest config), or all
three disks are gone, the configs are lost: `make down && make up`.

### Transactions (MVCC, snapshot isolation)

Every write makes a new **version** of the key, stamped with its shard's commit
timestamp (a counter per shard that moves with the shard). A transaction reads
one consistent snapshot and commits all its writes atomically, as one Raft entry.
Transactions stay inside **one shard**: keys that share a `{tag}` are hashed by
the tag alone, so `{ward-7}alice` and `{ward-7}bob` are always in the same shard.

```sh
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080
> begin {ward-7}alice serializable   # BEGIN serializable: shard 5, snapshot 12
> get {ward-7}bob                    # read at the snapshot
> put {ward-7}alice off              # buffered in the client
> commit                             # COMMITTED at 13, or ABORTED: read_conflict

go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo write-skew
```

| Isolation | Commit is refused when | Two doctors each take themselves off call |
|---|---|---|
| `snapshot` (default) | a key it **writes** got a newer version after its snapshot (`write_conflict`: first committer wins) | both commit: nobody is on call (**write skew**) |
| `serializable` | also: a key it **read** got a newer version after its snapshot (`read_conflict`) | the second one aborts: one doctor stays on call |

Isolation is chosen per transaction, so the `serializable` guarantee holds only when
**every** transaction that writes those keys uses it: a serializable alice and a
snapshot-isolation bob can still write skew. Since M9c `serializable` also checks
scanned ranges (phantoms), and `--min-isolation serializable` makes every writer
serializable, for clients that report every read (`RemoteTxn` does; a `GET /kv/K`
outside a transaction is not checked): see "Serializable transactions" below.

| HTTP | What it does |
|---|---|
| `POST /txn/begin?key=K` | goes through the log; answers `{"shard":S,"snapshot":T}` |
| `GET /kv/K?shard=S&snapshot=T` | the newest version of K at or before T (410 if T is older than the vacuum watermark) |
| `POST /txn/commit` (needs `X-Client-Id`, so a retry is applied once) | `{"shard","snapshot","isolation","reads":[...],"writes":[{"key","value","delete"}]}` → `{"committed":true,"commitTs":N}` or `{"committed":false,"reason":"write_conflict"}` |

Old versions are vacuumed: every 5 s the leader proposes a watermark (the shard
clock of 30 s ago), and versions no snapshot can read any more are deleted, at most
1024 stored versions per shard per log entry, so a transaction has 30 s. Metrics: `yad_txn_commits_total`, `yad_txn_aborts_total{reason}`,
`yad_mvcc_versions_vacuumed_total`; dashboard panel "Transactions per second".
`TestE2EBankTransfersSurviveLeaderKill` moves money between 8 accounts for 40 s
and deletes the owning group's leader pod halfway: every audit sees the same total.
An M7 cluster's data has no version headers and keys with `{braces}` hash to a
different shard, so move to M8 with `make down && make up`. An M8 server refuses to
start on an M7 Raft snapshot (`ErrStorageFormat`) instead of misreading it.

### Change stream (CDC)

Every committed write (a plain put or delete, or a whole transaction) is also an
**event** in its shard's change feed. An event's **position** is its commit
timestamp, so a shard's feed is numbered 1, 2, 3, … with no gaps, and it moves
with the shard. A consumer keeps one position per shard and asks for what came
after it; after a disconnect it asks again from the same position and gets every
event once.

```sh
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --watch all              # tail every shard from now
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --watch 5 --from snapshot # keys at a position, then the tail
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --watch 5 --from 0        # replay the feed (resyncs if trimmed)
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo cdc               # a count of orders per status, built from the stream
```

| HTTP | What it does |
|---|---|
| `GET /changes/S?after=P&limit=N&wait=MS&consumer=NAME` | events of shard S after position P, waiting up to 1 s for the first one: `{"shard","events":[{"ts","txn","writes":[{"key","value","delete"}]}],"clock","floor"}` (a key or value that isn't UTF-8 comes base64, with `"base64":true`); **410** if P is older than the feed keeps |
| `POST /changes/S/hold?at=T` (needs `X-Client-Id`; `&release=1` to release) | goes through the log: holds position T (default: now) so the vacuum can't pass it for 30 s; renew while paging |
| `GET /changes/S/snapshot?at=T&after=CURSOR&limit=N` | the shard's keys as they were at position T, paged by key (`next` is an opaque cursor); 410 if T is older than the version watermark |

The feed keeps events for at least 2 minutes (`ChangeRetention`), and never trims
past the version watermark, so the way back from a 410 always works: read a
snapshot at T (held, so paging can take as long as it needs), then follow the
feed after T. The Go client does this for you (`RemoteStore.FollowShard`). A shard
move carries only the events above the version watermark, so a consumer more than
30 s behind when its shard moves resyncs too. Metrics: `yad_cdc_events_sent_total`,
`yad_cdc_consumer_lag{consumer,shard}` (for requests that name a consumer),
`yad_cdc_feed_trimmed_total`; dashboard panels "CDC events sent" and "CDC consumer
lag". Positions of different shards are unrelated: there is no order across shards.
M9a snapshots carry the feed (format 9), and an M8 snapshot is refused: move with
`make down && make up`.

### Reads: ReadIndex, leases, followers

A plain `GET` used to go through the Raft log. Now the client picks the path
with `?read=` (CLI: `--read`, Go: `RemoteStore.ReadMode`); every path is
linearizable as long as its assumption holds:

| `read=` | Who answers | How it knows it is up to date | Assumes |
|---|---|---|---|
| `log` | the owner's leader | the read is a log entry, applied in order | nothing |
| `readindex` (default) | the owner's leader | it notes the commit index, then one heartbeat round to a majority confirms it still leads; it answers once it has applied that far | nothing |
| `lease` (opt-in) | the owner's leader | while a majority acked a heartbeat it sent less than 150 ms − 50 ms ago, no one else can be leader: it answers from its applied state; no lease → ReadIndex | the leader's clock never runs slower than a follower's by more than `--max-clock-drift` (50 ms) per election timeout, and never stops (a suspended VM) |
| `follower` | any replica of the owning group (forwarded round-robin) | it asks the leader for its ReadIndex, waits until it has applied that far, answers locally | nothing |

```sh
curl '127.0.0.1:8080/kv/k?read=follower'
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo reads   # p50/p90/p99 per path
```

`?snapshot=S` reads (M8) and `/changes` (M9a) also take `read=follower`: any
replica of the owner answers at S at or below its applied clock (waiting up to
1 s for it to get there). On the kind cluster a read took 25 ms to serve through the log, 0.15 ms with
ReadIndex and 0.021 ms from a lease (idle; with a writer on the same key: 32,
8.5 and 0.58 ms). A lease that fails gives silently stale data, so it is never the default:
`--default-read` (chart `defaultRead`, default `readindex`) sets the path of a GET
without `read=`. `--lease-reads=false` makes `read=lease` use ReadIndex (chart
`leaseReads`); `--max-clock-drift` sets the margin (`maxClockDrift`). Metrics:
`yad_reads_total{operation,path}` (counted where the read was served),
`yad_read_duration_seconds{path}`, `yad_raft_lease_held`; dashboard panels "Reads
per second by path", "Read latency p99 by path", "Leader lease held".

### Serializable transactions: range scans and phantoms

A transaction can **scan** a key range at its snapshot. A range has to stay
inside one `{tag}` (so inside one shard): a prefix like `{room-1}12:00/`, or
`[start, end)` with both ends under the same tag.

```sh
go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080
> begin {room-1}x serializable
> scan {room-1}12:00/           # 0 keys: the room is free
> put {room-1}12:00/alice booked
> commit                        # COMMITTED, or ABORTED: read_range_conflict

go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo phantom
```

`serializable` now checks, when the commit is applied, that no transaction that
committed after this one's snapshot wrote a key it read **or a key inside a range
it scanned**. A new key that appears inside a scanned range is a **phantom**: no
key that was read covers it, so M8's check missed it. The commit check reads the
shard's change feed between the snapshot and the commit, so it knows every key
written in between.

| Two people each scan "bookings for room 1 at 12:00", find none, and book | Result |
|---|---|
| `snapshot` | both commit: the room is double-booked |
| `serializable` with M8's check (point reads only) | both commit: the new booking is a phantom |
| `serializable` (M9c) | the second one aborts with `read_range_conflict` |

Every committed serializable transaction behaves as if it ran alone at its commit
point in the log, so the commit order is a serial order. A read-only transaction
reads one snapshot, which is a prefix of that order, so it still commits without
contacting the server. That holds only if **every** writer is serializable and
reports every read (`RemoteTxn` does; a `GET /kv/K` outside the transaction is not
checked):
start the servers with `--min-isolation serializable` (chart `minIsolation`) and a
snapshot-isolation commit is refused with 400. Plain `PUT`/`DELETE` are still
allowed, because a single blind write is serializable at its place in the log.
The default stays `snapshot`, so the snapshot-isolation demos keep working.

| HTTP | What it does |
|---|---|
| `GET /txn/scan?shard=S&snapshot=T&start=A&end=B&limit=N` | the keys in `[A, B)` visible at T (at most 1000 per page, `"more":true` if there are more), like a snapshot get: leader by default, any replica with `read=follower` |
| `POST /txn/commit-ranged` | a commit that also carries `"ranges":[{"start":base64,"end":base64}]`, the ranges a serializable transaction scanned (a scan cut short by its limit covers only up to its last key). A server older than M9c answers 404 here instead of committing without the ranges |

**Rolling upgrades.** Every Raft follower reports the protocol level of its build
in its AppendEntries replies. Once every replica of a group reports its level, the
leader writes `raise-protocol` into the log; `GET /status` shows it (`"protocol":2` since M9d: 1 = ranged commits, 2 = backup freezes).
Until then a ranged commit gets 503 (clients retry), and one already in the log
aborts with `ranges_not_enabled` on every replica. So `make up` over a running
cluster is safe; going back to an older build after the raise is not (use
`make down && make up`).

The Go client's `txn.Scan(range, limit)` / `txn.ScanPrefix(prefix, limit)` reads
page after page: limit 0 returns every key, and fewer keys than the limit means
the range has no more.

The commit check reads at most 4096 change-feed events; a serializable
transaction with more commits than that between its snapshot and its commit
aborts with `validation_too_long`. Metrics: `yad_txn_aborts_total{reason="read_range_conflict"}`,
`yad_txn_range_checks_total`, `yad_txn_range_events_scanned_total`; dashboard
panel "Serializable range checks". `internal/serialcheck` checks a history for
serializability (a cycle in Adya's serialization graph); the tests run seeded
random histories through it.

### Backups and full-cluster restore

M5 rebuilds **one** lost disk from S3. If every disk is lost (every group and the
controller), every node restores and then waits for a leader that never comes.
M9d adds backups of the whole cluster and a restore that starts it again.

```sh
make backup                       # prints the manifest: {"id":"backup-20261212T…",…}
make list-backups
# disaster: every YAD pod and disk gone, Floci (the bucket) still there
kubectl --context kind-yad scale statefulset -l app.kubernetes.io/name=yad --replicas=0
kubectl --context kind-yad delete $(kubectl --context kind-yad get pvc -o name | grep data-yad-)
make restore BACKUP=backup-20261212T…
```

**A backup is one consistent cut.** `POST /admin/backup` (internal token) on any
data pod freezes every group through its Raft log, and only once every group is
frozen does it copy each group's state machine and the controller's whole config
history. Then it thaws the groups and writes `backups/<id>/groups/<g>.snap`,
`backups/<id>/controller.snap` and, last, `backups/<id>/manifest.json` (size and
SHA-256 of every object). While a group is frozen its writes wait in the router
and are retried (tens to a few hundred ms; a pause longer than the router's 2 s
retry budget would show up as 503s). A shard caught in the middle of a move
is backed up mid-move and finishes moving after the restore.

**A restore starts a new incarnation.** `make restore` checks every object (SHA-256,
storage format, protocol, every shard held by exactly one group, the groups' configs
match the controller's), refuses while any YAD pod or disk exists, takes the next
**generation** (`restore/generations/<N>.json`, written only if absent, so of two
restores started at once exactly one wins), writes `restore/current.json` and scales
the StatefulSets back up. Each node with an empty disk claims its one fresh start,
seeds from its group's object and may vote at once (every replica starts from the
same bytes, at Raft term `generation × 2^20 + backup term`). A node that loses its
disk again later waits for the leader as in M5. A disk from before the restore
refuses to start, and so does any disk with data while the bucket can't be read
(Kubernetes retries); its old, lower term could never win a vote anyway. A backup
taken after a restore restores like any other (the generation goes above every
clock in it). If every replica of a group crashed between claiming and seeding, run
the restore again.

| What | After a restore |
|---|---|
| Writes acknowledged before the backup | all there |
| Writes after the backup | **lost** (RPO = time since the last `make backup`) |
| Change-feed consumers | `410` once, then resync from a snapshot (positions of the lost timeline never become valid again) |
| Open transactions | `snapshot_too_old` |
| Snapshots and markers | under `restores/<restore id>/…`; the old ones stay untouched |

| Server flag (a tool: runs, then exits) | Meaning |
|---|---|
| `--list-backups` | finished backups (those with a manifest) |
| `--verify-backup <id>` | download and check every object |
| `--restore-from-s3 <id>` | verify, refuse if a node of the backup still answers, make it the next incarnation |
| `--force` | with `--restore-from-s3`: go ahead although some nodes couldn't be reached to check they are stopped |

`--restore-from-s3` counts a node as stopped only if its address refuses the
connection. From the host, kind's pod names don't resolve, so it refuses unless
`--force`; `make restore` checks for YAD pods and PVCs itself and then passes `--force`.

Backups need every replica of every group on this build (protocol level 2, shown in
`/status`). Each new controller config is also copied to
`<prefix>controller/configs/<num, 10 digits>.json`. Restoring only the controller while keeping
the groups' newer writes is not supported.

The first `make up` downloads about 1–2 GB of images and can take 15 minutes or
more; later runs load the monitoring images from the local Docker cache. If you
change the `kube-prometheus-stack` version, update
`infra/main/monitoring-images.txt` too (a stale list only means slower installs).

**Credentials:** none are in the code. Every infrastructure secret comes from
`.env` (git-ignored, excluded from Docker builds; see `.env.example`): the Grafana
admin password, Floci's login and the token the groups use to move shards. The scripts read `.env` line by line without
executing it and stop with a clear message if a value is missing. Changing the
password in `.env` and running `make up` again restarts Grafana with the new one.
Floci's login replaces any AWS login in your shell, so real keys are never sent
to the emulator; against real AWS, OpenTofu uses your normal AWS credentials and
`infra/main` is initialised without `floci.s3.tfbackend`. Run other OpenTofu
commands through `bash scripts/tofu.sh <command>`.

All services listen on `127.0.0.1` only.
