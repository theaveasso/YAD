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
   a 3-pod StatefulSet with a disk per pod.

| What | Where |
|---|---|
| YAD (any pod; followers forward to the leader) | `curl -X PUT localhost:8080/kv/color -d blue` |
| Grafana, dashboard "YAD" | http://localhost:3000, user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env` |
| Prometheus | http://localhost:9090 |
| Pods | `kubectl --context kind-yad get pods` |

Try deleting the leader while watching the dashboard:

![Deleting the leader pod: yad-2 takes over within one 5 s step and requests keep flowing](docs/images/leader-failover.gif)

```sh
kubectl --context kind-yad delete pod yad-0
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
| `network-partition.yaml` | Every 20 s, cut one random pod off from the other two for 8 s |
| `network-delay.yaml` | Every 40 s, add 20 ms ± 10 ms to one pod's traffic for 10 s |

```sh
make chaos-start        # apply the schedules
make chaos-kill-leader  # find the leader and have Chaos Mesh kill it
make chaos-stop         # remove every experiment
```

![Chaos Mesh kills the leader three times: one leader per term, terms only go up, requests keep flowing](docs/images/chaos-leader-kills.gif)

`TestE2ELinearizableUnderChaos` runs 6 clients against `127.0.0.1:8080` for 60 s
with the schedules on and the leader killed every 20 s (at 10 s, 30 s, 50 s, between the partitions), records every call with
its start and end time, and runs the linearizability checker on the history. A
write that timed out counts as "may have happened, at any time after it
started", not as a failure. The same test asks Prometheus about that minute:
one leader per term, terms never go down, successful requests at every step.

Request metrics count each client request once, on the pod the client called
(a forwarded request is not counted again by the leader); outcomes are `ok`,
`not_found`, `bad_request`, `not_leader`, `timeout`, `forward_failed`,
`cancelled` and `error`.

### Snapshots in S3

Every node uploads each Raft snapshot it takes to the `yad-snapshots` bucket on
Floci (`snapshots/node-<id>/<index>-<term>.snap`). A node that starts with an
empty disk downloads the newest snapshot from any node, installs it, and catches
up from the leader. Until it has caught up it neither votes nor starts elections.

Wipe a node's disk and watch it come back:

```sh
kubectl --context kind-yad delete pvc data-yad-1 --wait=false
kubectl --context kind-yad delete pod yad-1
kubectl --context kind-yad logs yad-1 | grep restore
```

| Server flag | Meaning |
|---|---|
| `--s3-bucket` | Bucket for snapshots; empty (the default) turns upload and restore off |
| `--s3-endpoint` | e.g. `http://floci:4566`; empty means AWS for `--s3-region` |
| `--s3-region` | Default `us-east-1` |

Startup with an empty disk: S3 unreachable → the node exits and Kubernetes
retries; no readable snapshot but the cluster has committed before (marker
`cluster/initialised`) → it starts empty and waits for the leader; nothing in the
bucket → a new cluster, normal start. A leader that loses contact with a majority
steps down (check-quorum).

**Known stall:** if two of the three disks are wiped and the leader was one of
them, both restored nodes wait and the survivor can't win alone, so there is no
leader. Recovery (acknowledged writes may be lost): `make down`, `make up`, reload.

The login comes from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`; on Kubernetes
these are a Secret made from `FLOCI_*` in `.env`. Metrics:
`yad_snapshot_uploads_total{outcome}` and `yad_snapshot_restored_index`, both on
the Grafana dashboard.

The first `make up` downloads about 1–2 GB of images and can take 15 minutes or
more; later runs load the monitoring images from the local Docker cache. If you
change the `kube-prometheus-stack` version, update
`infra/main/monitoring-images.txt` too (a stale list only means slower installs).

**Credentials:** none are in the code. Every infrastructure secret comes from
`.env` (git-ignored, excluded from Docker builds; see `.env.example`): the Grafana
admin password and Floci's login. The scripts read `.env` line by line without
executing it and stop with a clear message if a value is missing. Changing the
password in `.env` and running `make up` again restarts Grafana with the new one.
Floci's login replaces any AWS login in your shell, so real keys are never sent
to the emulator; against real AWS, OpenTofu uses your normal AWS credentials and
`infra/main` is initialised without `floci.s3.tfbackend`. Run other OpenTofu
commands through `bash scripts/tofu.sh <command>`.

All services listen on `127.0.0.1` only.
