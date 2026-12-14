# DDIA â†’ YAD: chapter map

One line of theory, one thing we build. Chapter numbers follow the
1st edition of *Designing Data-Intensive Applications*.

| Ch | Title | Core idea | What we build | Milestone |
|---|---|---|---|---|
| 1 | Reliable, Scalable, Maintainable | Faults â‰  failures; describe load and measure performance with percentiles (p99), not averages | Single-node in-memory KV + CLI, latency histogram (p50/p99) from day one | M0 |
| 2 | Data Models & Query Languages | The data model shapes what's easy to query; key-value is the simplest base others build on | Define YAD's API: `Get / Put / Delete / Scan(range)`; ordered keys so range scans work later | M0 |
| 3 | Storage & Retrieval | Logs + indexes. LSM-trees (append-only, write-fast) vs B-trees (in-place, read-fast) | LSM engine: WAL, skiplist memtable, SSTables, sparse index, bloom filter, compaction, crash recovery | M1 |
| 4 | Encoding & Evolution | Data outlives code; encodings need backward/forward compatibility | Versioned on-disk formats (SSTable v1 and v2 both read, frozen golden files; the Raft state file migrates its old single-file layout); gob over `net/rpc` between nodes | M1–M2 |
| 5 | Replication | Leaders, followers, replication lag, and the read-your-writes / monotonic-read problems it causes | Raft log replication across 3 nodes; leader-only reads first, follower reads later | M2 |
| 6 | Partitioning | Split data so it scales: key-range vs hash partitioning, rebalancing, request routing | 12 hash shards (FNV-1a) over several Raft groups; a shard controller maps shards to groups; any pod routes; shards move live to a new group. No range partitioning, so a scan stays inside one shard | M7 |
| 7 | Transactions | ACID in practice; isolation levels and the anomalies each allows (dirty reads, lost updates, write skew) | MVCC versions stamped with a per-shard commit clock; single-shard transactions under snapshot isolation (first committer wins) and a simple serializable check; the two-doctors write-skew demo; full SSI and cross-shard later | M8 (+M9c) |
| 8 | Trouble with Distributed Systems | Networks drop/delay, clocks lie, processes pause — nothing is certain without quorums | Fault layer in our transport (drop/delay/partition), Chaos Mesh in-cluster. Safety never depends on clocks, except opt-in lease reads, which assume a bounded clock drift and a test shows what breaks when the clock lies | M3, M6, M9b |
| 9 | Consistency & Consensus | Linearizability, ordering, and consensus (Raft/Paxos) as the tool to agree under faults | Raft: election with pre-vote and check-quorum, persistence, snapshots, ReadIndex and leases; static membership (no membership changes). A linearizability checker written from scratch (Wing–Gong/Lowe search with memoisation) | M2–M3, M9b |
| 10 | Batch Processing | Unix philosophy at scale: immutable inputs, derived outputs, MapReduce/dataflow | Consistent cut of every group and the controller written to S3 (M9d), the input an offline batch computation would read; none is built yet | M5, M9d |
| 11 | Stream Processing | Logs as the source of truth; change data capture (CDC) and event streams | A per-shard change feed written in the same apply as each write: gap-free, resumable, consumers resync from a snapshot | M9a |
| 12 | Future of Data Systems | Unbundle the database: compose specialised systems around a log; verify, don't just trust | Write-up: YAD as a log + derived views; end-to-end correctness checks as a habit | M9+ |

Infra that runs underneath all of it: **kind** (Kubernetes), **OpenTofu**,
**Floci** (local AWS: S3 + IAM), **Prometheus/Grafana**, **Chaos Mesh**.
