# How YAD works

The packages, the write path, what YAD guarantees and how each guarantee is tested, its limitations, measured numbers and the milestones. The short version, with the architecture diagram, is the [README](../README.md).

## The code

| Package | What it is |
|---|---|
| `client` | The Go client: get, put, delete, scan, transactions, snapshots, the change feed |
| `local` | A real cluster inside one process, for examples and tests |
| `examples/` | Four programs: basics, transactions, batch, stream |
| `cmd/yad-server`, `cmd/yad` | The server and the command-line client |
| `internal/raft` | Raft: elections, log replication, snapshots, ReadIndex and leases |
| `internal/lsm` | The storage engine: WAL, memtable, SSTables, compaction |
| `internal/kvraft` | The replicated state machine: MVCC, transactions, the change feed, shard moves |
| `internal/kvhttp` | The server's HTTP API, routing and forwarding; the only place kvraft meets HTTP |
| `internal/kvclient` | The HTTP client the CLI, the tests and `client` share |
| `internal/wire` | What crosses the wire: request and response types, headers, errors |
| `internal/datanode` | Starts one data replica, for `yad-server` and `local` alike |
| `internal/shardctrl` | The shard controller: which group owns which shard |
| `internal/backup`, `internal/snapshotarchive`, `internal/objectstore` | Consistent cluster backups and snapshots in S3 |
| `internal/linearizability`, `internal/serialcheck`, `internal/txnworkload` | The checkers and workloads the tests use |

## The write path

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
- **Wiping a disk without S3 is unsafe.** Without `--s3-bucket` (the `docker compose` setup), a node with an empty disk rejoins as a voter that has forgotten its votes and log, which breaks Raft's assumption. With S3 it restores and waits until it has caught up; [two narrow windows](journal/ch-m5-s3-snapshots.md) remain.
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
- **Kubernetes:** Chaos Mesh kills pods, partitions and slows the network while recording clients check every answer ([guide](guide.md#chaos)).

## Numbers

Measured on one machine (i7-13700K, Windows 11); they show trends, not a capacity claim.

| What | Before | After |
|---|---|---|
| Raft log append with a 64 MiB snapshot on disk (snapshot moved to its own file) | 78–244 ms | ~4.5 ms |
| LSM point read (SSTable format 2 adds a CRC32 per entry) | 2.6 µs | 3.0 µs |

Read latency by path on the kind cluster, idle: through the log 25 ms, ReadIndex
0.15 ms, lease 0.021 ms (`go run ./cmd/yad --engine remote --addrs 127.0.0.1:8080 --demo reads`).

## Milestones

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
