# YAD — Design

*A distributed key-value store built from scratch while reading
Designing Data-Intensive Applications (DDIA), deployed with real
infrastructure-as-code, and shared in public.*

Status: living document. Updated as the project grows.

## Intent and why

- **What it must prove:** the author understands replication, partitioning,
  consensus, transactions and failure handling *from the inside*, and can
  deploy and operate what they build.
- **How:** each DDIA chapter becomes a working, demoable feature, posted publicly
  (LinkedIn / X / blog) as it lands.
- **Open-ended by design.** There is no "done". The project is a growing system
  plus a public log of what was learned. Milestones are an ordered backlog, not
  deadlines. Any milestone that ships is a complete, showable state.

## Goals

1. Every milestone leaves the system **runnable and demoable** (a command, a
   test, or a recording someone can watch).
2. Core distributed pieces are **written by hand** (storage engine, Raft,
   partitioning, MVCC) — not wrapped libraries.
3. Correctness is **proven, not claimed**: linearizability checking under
   injected faults.
4. The whole environment comes up from code: `tofu apply` on a laptop.
5. Each milestone produces a **public artifact**: a post, a diagram, a GIF/video,
   benchmark numbers.

## Non-goals

- Production readiness, a SQL layer, or competing with etcd/CockroachDB.
- Real cloud spend. Everything runs locally (cloud is an optional later milestone).
- A UI beyond Grafana dashboards and a CLI.

## Anti-goals (failure even if it "works")

- A tutorial Raft clone with no tests under failure.
- Using `hashicorp/raft`, `etcd/raft`, Pebble, BadgerDB, etc. for the parts the
  project claims to build.
- Long stretches with nothing to show publicly.
- A repo someone can't run or understand in 5 minutes (README must have a
  one-command demo and an architecture diagram).

## Constraints

- Author works ~8 h/day; wants visible output fast.
- Local only: Windows 11 + Docker Desktop (~8 GB RAM for Docker).
- Language: **Go**.

## Approaches considered

| Option | Trade-off | Outcome |
|---|---|---|
| **Distributed KV store from scratch** | Hardest (Raft ~2 weeks), but covers nearly every DDIA chapter | **Chosen** |
| Kafka-style distributed log | Simpler; thin on consensus and transactions | Rejected |
| Product on top of Postgres/Kafka/CDC/k8s | Fastest to demo; shows *using* distributed systems, not building them | Rejected |

Infra choices:

- **kind** (Kubernetes in Docker) for the cluster — local, free, multi-node.
- **Floci** (open-source local AWS emulator, `localhost:4566`) for AWS services.
  Chosen over LocalStack. EKS emulation is not assumed; Kubernetes runs in kind.
- **OpenTofu** with the AWS provider pointed at Floci. Switching to real AWS =
  changing the endpoint config.

## Architecture

```mermaid
flowchart TB
    client["Client CLI / gRPC API"]

    subgraph kind["kind cluster"]
        direction TB
        subgraph shard["Raft group (one per shard; many shards from M7)"]
            direction LR
            n1["node 1<br/>Raft · MVCC · LSM"]
            n2["node 2<br/>Raft · MVCC · LSM"]
            n3["node 3<br/>Raft · MVCC · LSM"]
            n1 <--> n2
            n2 <--> n3
            n1 <--> n3
        end
        obs["Prometheus + Grafana"]
        chaos["Chaos Mesh"]
    end

    s3[("S3 on Floci<br/>localhost:4566")]
    tofu["OpenTofu"]

    client --> n1
    client --> n2
    client --> n3
    n1 -- "snapshots / SSTables" --> s3
    n2 -- "snapshots / SSTables" --> s3
    n3 -- "snapshots / SSTables" --> s3
    obs -. scrapes .-> shard
    chaos -. "kills / partitions" .-> shard
    tofu -- "creates cluster, Helm releases" --> kind
    tofu -- "buckets, IAM, own state" --> s3
```

Layers, bottom-up:

1. **Storage engine** — WAL, memtable (skiplist), SSTables, sparse index,
   bloom filters, compaction.
2. **Replication** — Raft: leader election, log replication, persistence,
   snapshots, membership changes.
3. **Partitioning** — keyspace split into shards, each its own Raft group;
   rebalancing.
4. **Transactions** — MVCC with snapshot isolation (later: serializable).
5. **Object storage** — snapshot/SSTable upload to S3; a new or wiped node
   restores from S3.
6. **Operations** — metrics, dashboards, chaos experiments, linearizability
   checker in CI.

## Roadmap (ordered backlog, open-ended)

Each milestone: code + tests + README section + a public post.

```mermaid
flowchart LR
    M0["M0<br/>Skeleton +<br/>in-memory KV"] --> M1["M1<br/>LSM engine"]
    M1 --> M2["M2<br/>Raft basics"]
    M2 --> M3["M3<br/>Raft hardening +<br/>checker"]
    M3 --> M4["M4<br/>kind + OpenTofu<br/>+ Floci"]
    M4 --> M5["M5<br/>S3 snapshots"]
    M5 --> M6["M6<br/>Chaos Mesh"]
    M6 --> M7["M7<br/>Partitioning"]
    M7 --> M8["M8<br/>MVCC + SI"]
    M8 --> M9["M9+<br/>open backlog"]
    M9 -.-> APP["Phase 2<br/>real application<br/>on YAD"]
```

| # | Milestone | DDIA | Demo / post |
|---|---|---|---|
| M0 | Repo skeleton, CI, single-node in-memory KV with CLI | Ch 1 | "Day 1: starting a database from scratch" |
| M1 | LSM storage engine: WAL, memtable, SSTables, compaction, crash recovery | Ch 3 | Kill -9 mid-write, data survives; LSM vs naive benchmarks |
| M2 | Raft: election + log replication, 3 nodes on localhost | Ch 5, 9 | Kill the leader, watch re-election |
| M3 | Raft hardening: persistence, snapshots, linearizability checker | Ch 9 | Checker passes under random partitions |
| M4 | Deploy: kind + OpenTofu + Floci, StatefulSet, Prometheus/Grafana | — | `tofu apply` → live dashboard GIF |
| M5 | S3 snapshots + restore via Floci | Ch 3, 5 | Wipe a node's disk, it rebuilds from S3 |
| M6 | Chaos Mesh experiments in-cluster, checker running against the cluster | Ch 8 | Dashboard stays correct while chaos kills leaders |
| M7 | Partitioning: multiple Raft groups, routing, rebalancing | Ch 6 | Add a node, shards move live |
| M8 | MVCC + snapshot isolation transactions | Ch 7 | Write-skew demo and how isolation level changes it |
| M9+ | Open backlog: serializable isolation, cross-shard transactions, full-cluster restore from S3, secondary indexes, CDC stream out (Ch 11), batch export (Ch 10), real-AWS deploy, follower reads, leases, multi-region simulation | 10–12 | One post each |

Ordering rationale: infra (M4–M6) lands right after single-group Raft works, so
the visible "it survives chaos" story arrives early, and later features
(partitioning, transactions) are developed against the real deploy setup.

## Phase 2 (later, if time allows): a real application on YAD

Once the core is solid, build a real application that uses YAD as its
storage, so the system is exercised by real traffic patterns instead of only
tests. Not designed yet: the app idea, scope and stack get their own design
doc when Phase 2 starts. Direction only:

- The app should lean on YAD's distinctive features (transactions, CDC stream,
  range scans, surviving node failure), not just `Get`/`Put`.
- Its workload should surface real problems (hot keys, skew, read/write ratios)
  that feed back into YAD improvements.

## Testing strategy

- Unit tests per package; deterministic tests for Raft using a simulated
  network/clock where practical.
- A history-recording client + linearizability checker (e.g. Porcupine) run
  locally, in CI, and against the kind cluster under Chaos Mesh.
- Benchmarks published with each storage/replication milestone.

## Public-sharing rhythm

- One post per milestone (minimum), each with something visual: diagram,
  terminal recording, Grafana GIF, or benchmark chart.
- `docs/journal/` in the repo: short notes per chapter (what the book says,
  what surprised me while building it).
- `docs/chapters.md`: chapter-by-chapter map of DDIA ideas to YAD features.

## Design decisions (open to change)

- **Transactions scope:** M8 is single-shard snapshot isolation. Cross-shard
  transactions (2PC or Percolator-style, shared timestamp oracle) are their own
  later milestone in the M9+ backlog. M7's MVCC key format should still carry a
  timestamp so that later step needs no rewrite.
- **Floci + OpenTofu bootstrap:** Floci runs as its own Docker container
  outside kind, attached to the kind Docker network so pods reach it by name.
  Two OpenTofu stages, then a `make up` wrapper that runs them in order:

  ```mermaid
  flowchart LR
      A["Start Floci<br/>(docker)"] --> B["infra/bootstrap<br/>local state;<br/>creates state bucket"]
      B --> C["infra/main<br/>S3 backend on Floci;<br/>kind, buckets, IAM, Helm"]
  ```

- **M5 restore scope:** single-node rebuild first (download latest snapshot
  from S3, then catch up from the leader via Raft). Full-cluster disaster
  recovery from S3 is an M9+ backlog item.
- **Fault injection fallback:** M3 adds a fault layer in the app's own
  transport (drop / delay / partition messages). It powers deterministic tests
  and is the fallback if Chaos Mesh network faults don't work on Docker
  Desktop's WSL2 kernel. Chaos Mesh pod-kill is still the M6 target.

## Who writes the code

**M0–M4:** the author wrote the core logic by hand; Claude coached (scaffolding,
signatures, tests; the author wrote the meaningful 10–40 lines per step).

**M5–M9 (decided 2026-12-11):** Claude builds each milestone end to end (plan,
code, tests, infra, journal, post draft). The author studies and refactors the
result afterwards, so code must stay easy to read line by line: descriptive
names, small files, simple Go, and a journal entry per milestone that explains
the why. Posts for these milestones say they were built with an AI coding agent
and then studied and reviewed.

**M9 scope (decided 2026-12-11):** four sub-milestones, in this order:
M9a CDC stream, M9b follower reads with leader leases, M9c serializable
isolation, M9d full-cluster restore from S3.

## Left to the builder

- Package layout, RPC framework (gRPC vs net/rpc vs HTTP), serialization format.
- Exact SSTable file format and compaction strategy (size-tiered vs leveled) —
  pick one, document why.
- Which Floci services beyond S3/IAM to use.
- Helm chart vs plain manifests for the StatefulSet.
