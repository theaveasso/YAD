# YAD

A distributed key-value store in Go, built from scratch while reading
*Designing Data-Intensive Applications*: an LSM-tree storage engine, Raft with no
consensus library, hash sharding over several Raft groups, MVCC transactions, a
change stream, and consistent backups to S3. Standard library only.

It is a learning system, not a production database: every guarantee below is
backed by a test, and every limitation is written down.

## Architecture

```mermaid
flowchart LR
    client([client]) -->|HTTP /kv/K| router

    subgraph pod["any data pod"]
        router["router<br/>shard = FNV-1a(key) mod 12"]
    end

    router -->|owner's leader| leader

    subgraph group["replica group (3 pods, one Raft group)"]
        leader["Raft leader"] -->|AppendEntries| f1["follower"]
        leader -->|AppendEntries| f2["follower"]
        leader --> apply["apply: MVCC versions<br/>+ change-feed event"]
        apply --> lsm[("LSM engine<br/>WAL · skiplist · SSTables")]
        leader --> state[("raft-state + snapshot file<br/>fsynced")]
    end

    ctrl["shard controller<br/>(its own Raft group)"] -.->|"config: shard → group"| router
    leader -.->|snapshots, backups| s3[("S3")]
```

**A write, end to end** (`kvraft/server.go`, `raft/node.go`):

1. Any pod's router hashes the key to one of 12 shards and forwards it to the
   leader of the group that owns that shard.
2. The leader appends the command to its Raft log and fsyncs it.
3. Followers append and fsync; the leader counts a majority, only for entries of
   its own term.
4. Each replica applies the entry in log order: a new MVCC version of the key and
   one event in the shard's change feed, written to the LSM in one batch.
5. The leader answers the client.

**Where durability comes from.** A write is acknowledged once it is fsynced in the
Raft log of a majority. The LSM is a view rebuilt from Raft: on restart a node
reconciles its LSM with its Raft snapshot and replays the log after it. A store
error while applying a committed entry stops the node rather than letting it skip
a write its peers applied.

## Guarantees

| What | Guarantee | Checked by |
|---|---|---|
| Writes | linearizable | linearizability checker over histories with partitions, crashes and restarts |
| Reads (`log`, `readindex` default, `follower`) | linearizable, no timing assumptions | the same checker, per read path |
| Reads (`lease`, opt-in) | linearizable **if** clocks drift less than `--max-clock-drift` and processes don't pause | a test with a lying clock shows the stale read it allows |
| Transactions | single shard; snapshot isolation, or serializable (write skew and phantoms caught) | bank and booking workloads under faults; a serializability cycle checker |
| Retries | applied once per `X-Client-Id` + sequence, also across shard moves | duplicate-retry tests |
| Change feed | per shard, gap-free, every committed write once, resumable | consumer rebuild tests under faults |
| Backups | one consistent cut of every group and the controller | cut checks; full restore from S3 in CI |

## Limitations

- **Static membership.** Each group has a fixed set of 3 replicas; no Raft membership changes.
- **Wiping a disk without S3 is unsafe.** Without `--s3-bucket` (the `docker compose` setup), a node with an empty disk rejoins as a voter that has forgotten its votes and log, which breaks Raft's assumption. With S3 it restores and waits until it has caught up; [two narrow windows](docs/journal/ch-m5-s3-snapshots.md) remain.
- **A group's data must fit in memory.** Snapshots are full logical dumps, built and restored in memory.
- **Large snapshots to lagging followers are untested.** A snapshot goes in one RPC with a 200 ms timeout.
- **Transactions stay inside one shard.** Keys that share a `{tag}` share a shard.
- **Compaction merges every table at once**, under the same lock as writes.
- **Leases trade safety for speed** and stay opt-in.

## How it is tested

```sh
go test -race -short ./...                              # unit and in-process cluster tests
go test -count=1 -run 'TestCluster' ./cmd/yad-server/   # real processes, real disks, kill -9
```

- **Raft:** the paper's Figure 8 scenario (reliable and unreliable networks), pre-vote, check-quorum, persistence across crashes, snapshot install, an in-memory network that drops, delays and partitions.
- **Linearizability:** a Wing–Gong/Lowe-style checker written from scratch runs over recorded histories. Negative controls prove it catches stale reads when they are allowed to happen.
- **Storage:** a child process is killed mid-write (overlapping flushes and compactions) and every acknowledged write must come back. A torn or corrupt WAL tail is cut at the last whole record; a flipped bit in an SSTable (format 2) or a Raft snapshot file gives an error, never wrong data.
- **Failure on purpose:** a store that fails during apply must stop the node.
- **Kubernetes:** Chaos Mesh kills pods, partitions and slows the network while recording clients check every answer ([guide](docs/guide.md#chaos)).

## Numbers

Measured on one machine (i7-13700K, Windows 11); they show trends, not a capacity claim.

| What | Before | After |
|---|---|---|
| Raft log append with a 64 MiB snapshot on disk (snapshot moved to its own file) | 78–244 ms | ~4.5 ms |
| LSM point read (SSTable format 2 adds a CRC32 per entry) | 2.6 µs | 3.0 µs |

Read latency by path on the kind cluster, idle: through the log 25 ms, ReadIndex
0.15 ms, lease 0.021 ms (`go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo reads`).

## Run it

Three nodes, one group, with Docker:

```sh
docker compose up -d --build
curl -X PUT localhost:8000/kv/color -d blue
curl localhost:8000/kv/color
docker compose kill node0        # kill a node; the others elect a leader and keep serving
curl localhost:8001/kv/color
```

The full setup (kind + OpenTofu + a local S3, two groups and a controller, Prometheus and
Grafana, Chaos Mesh, backups and restore) is one `make up`; see the [guide](docs/guide.md).

## Where things are

| Path | What |
|---|---|
| `internal/lsm` | storage engine: WAL, skiplist memtable, SSTables with sparse index, Bloom filter and checksums, compaction |
| `internal/raft` | Raft: elections with pre-vote, replication, snapshots, ReadIndex, leases, persistence |
| `internal/kvraft` | the replicated state machine: routing, shards, MVCC, transactions, change feed, backups |
| `internal/shardctrl` | the shard controller |
| `internal/linearizability`, `internal/serialcheck` | the history checkers |
| `cmd/yad-server`, `cmd/yad` | server and CLI |
| `deploy/`, `infra/` | Helm chart, Chaos Mesh experiments, OpenTofu |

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
| M9d | Consistent backups of the whole cluster to S3, and a full restore when every disk is gone |

More: [guide](docs/guide.md) (flags, endpoints, metrics, operations) ·
[design](docs/superpowers/specs/2026-12-09-yad-design.md) ·
[journal](docs/journal/) (one chapter per milestone, with the reasoning) ·
[DDIA chapter map](docs/chapters.md)
