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
go test -tags e2e -count=1 -v ./deploy/e2e
```

`make down` deletes the cluster and Floci's data.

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
