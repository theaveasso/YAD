# YAD

The ideas of *Designing Data-Intensive Applications*, built from scratch in Go:
a storage engine, consensus, sharding, transactions and change streams, each one
checked by tests that inject faults. Standard library only.

## Try it

```sh
go run ./examples/transactions   # a 3-node cluster in this process, 8 writers moving money, the total still adds up
```

Or three containers, then kill one:

```sh
docker compose up -d --build
curl -X PUT localhost:8000/kv/color -d blue
docker compose kill node0        # kill a node: the other two elect a leader
curl localhost:8001/kv/color     # blue
```

## Use it from Go

```go
db, err := client.Dial("localhost:8000,localhost:8001,localhost:8002")
err = db.Update(ctx, func(txn *client.Txn) error {
    seats, err := txn.Get("{flight}LH400/seats")
    if err != nil {
        return err
    }
    left, _ := strconv.Atoi(string(seats))
    if left == 0 {
        return errSoldOut                  // nothing is committed
    }
    return txn.Put("{flight}LH400/seats", []byte(strconv.Itoa(left-1)))
})                                         // run again if another booking got there first
```

| Example | What it shows |
|---|---|
| [`basics`](examples/basics/main.go) | Put, get, delete and a prefix scan |
| [`transactions`](examples/transactions/main.go) | Concurrent transfers; conflicts retried, no money created or lost |
| [`batch`](examples/batch/main.go) | A job that counts over a snapshot while writers carry on |
| [`stream`](examples/stream/main.go) | A derived view kept in step through the change feed |

Each runs with `go run ./examples/<name>` against a cluster in the same process, or `-addr` for a running one.
Keys that share a `{tag}` live in one shard: they can be scanned together and changed in one transaction.

## DDIA, idea by idea

| Ch | The idea | What YAD builds |
|---|---|---|
| 3 | Append, then merge: LSM-trees | WAL, skiplist memtable, SSTables with a sparse index, Bloom filter and checksums, compaction |
| 4 | Data outlives code | Versioned on-disk formats; old files still load |
| 5 | Replication | Raft log replication; reads from the leader, by ReadIndex, by lease or from a follower |
| 6 | Partitioning | 12 hash shards over several Raft groups, a shard controller, shards moved live |
| 7 | Isolation levels and their anomalies | MVCC; snapshot isolation; serializable catches write skew and phantoms |
| 8 | Networks drop, clocks lie, processes pause | A network that drops and partitions, Chaos Mesh, `kill -9`; leases state their clock bound |
| 9 | Linearizability and consensus | Raft with no library, and a checker that verifies every recorded history |
| 11 | The log as the source of truth | A gap-free change feed per shard; consistent backups of the whole cluster to S3 |

```mermaid
flowchart LR
    client([client]) -->|HTTP| router["router<br/>hash(key) → shard"]
    router -->|"shard's leader"| leader
    subgraph group["Raft group (3 replicas)"]
        leader["leader"] --> f1["follower"]
        leader --> f2["follower"]
        leader --> lsm[("LSM engine")]
    end
    ctrl["shard controller"] -.->|"shard → group"| router
    leader -.->|backups| s3[("S3")]
```

A write is acknowledged once a majority has it on disk in the Raft log.
The LSM is a view rebuilt from that log.

## Not built

Membership changes, transactions across shards, snapshots larger than memory.
The full list, the guarantees and the test behind each one are in
[how it works](docs/how-it-works.md).

## More

[How it works](docs/how-it-works.md) · [Guide](docs/guide.md) (Kubernetes, S3,
chaos, every flag) · [Chapter map](docs/chapters.md) · [Journal](docs/journal/)
(one chapter per milestone, with the reasoning)
