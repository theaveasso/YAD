# A public client, an in-process cluster, and examples

Date: 2026-12-14. Status: proposed.

## Why

YAD is a learning project in DDIA's ideas, and its code is read as much as it is
run. Today everything lives under `internal/`, so nobody outside the module can
use it as a database, and the HTTP layer is woven through the replicated state
machine (`internal/kvraft`, 4,500 lines, of which about 1,700 are HTTP). The goal
is code that reads cleanly in layers: a database core with no HTTP in it, a
transport around it, a small public client, and short examples that show what a
data engineer does with it.

## Goals

- A public `client` package: read, write, delete, scan, transactions, a
  consistent snapshot of a shard, and following the change feed.
- A public `local` package that starts a real cluster inside the calling
  process, so `go run ./examples/...` needs no Docker.
- Four examples, one `main.go` each, read top to bottom:
  1. `examples/basics`: put, get, delete, scan.
  2. `examples/transactions`: bank transfers under concurrency; the total never changes (DDIA ch. 7).
  3. `examples/batch`: orders per customer computed over a snapshot (DDIA ch. 10, MapReduce in miniature).
  4. `examples/stream`: a derived view kept in sync from the change feed (DDIA ch. 11).
  Each takes `-addr host:port,...`; without it, it starts a local cluster.
- `internal/kvraft` no longer imports `net/http`.

## Non-goals

- No change to the wire format, the Raft protocol, the on-disk formats or any
  guarantee. Existing clusters and CLI scripts keep working.
- No cross-shard snapshot in the client (a cut across every shard exists only
  inside backups; the examples keep related keys in one shard with a `{tag}`).
- No new features in the server. This is a move and a tidy-up, not a rewrite.
- The S3 library swap and the remaining audit items are separate pieces of work.

## Anti-goals

- A public API that leaks internal names (`Command`, `OperationPut`, config
  numbers, Raft terms). Anything a user must understand to call it is API.
- Examples that need explanation outside the file, or that hide the interesting
  part in helpers.
- Big-bang moves that leave the tree red between commits.

## Constraints

- Go's `internal/` rule: `client` and `local` must live outside `internal/`.
- No import cycles: `client` must not import `internal/kvraft`, because kvraft's
  tests need a client. The JSON request and response types move to a new
  `internal/wire` package that both import. Note that this is still allowed:
  `client` is in the same module, so it may import `internal/wire`.
- Each commit builds and passes `go test -race -short ./...`; the heavy CI tests
  pass at the end of each phase.
- Code style: descriptive names, no one-letter variables, minimal comments, doc
  comments of one line on exported names.

## Approaches considered

- **A. Public client; examples against a running cluster.** Realistic, small API,
  but every example needs `docker compose up` first.
- **B. Embedded database only.** `go run` just works, but turns the test harness
  into a large public API and shows a usage nobody has with a distributed store.
- **C. Both (chosen).** A public client, plus a small `local.Start` that runs a
  real cluster in-process. Examples run anywhere and also against a real
  cluster with `-addr`. Cost: two public packages to keep tidy instead of one.

## Design

### Layers after the change

```
client/            public: Dial, Client, Txn, Snapshot, Follow        (imports internal/wire)
local/             public: Start, Cluster                              (wires the server packages)
examples/*/        one main.go each                                    (imports client, local)
cmd/yad-server/    flags and process wiring                            (imports kvhttp, kvraft, raft, ...)
cmd/yad/           CLI, now on top of client
internal/kvhttp/   all of the server's HTTP: public handlers, router and
                   forwarding, shard and backup endpoints, and the HTTP
                   ShardTransport and backup group client
internal/wire/     JSON request/response types and the HTTP header names
internal/kvraft/   the replicated state machine: apply, MVCC, transactions,
                   change feed, migration, backup capture. No net/http.
```

### `internal/kvraft` boundary

`kvraft.Server` exposes Go methods the HTTP layer calls, instead of the HTTP
layer reaching into it. Shards already move through the `ShardTransport`
interface and configurations come through `ConfigSource`; both keep their
shape and their HTTP implementations move to `kvhttp`. The router (which
group owns a key, which address is the leader, retry and forward) is request
routing and moves to `kvhttp` whole. What the router needs from the server
(execute locally, the current configuration number, whether this group serves
a shard) becomes exported methods.

### `client`

```go
client, err := client.Dial("127.0.0.1:8000,127.0.0.1:8001")
defer client.Close()

err = client.Put(ctx, "color", []byte("blue"))
value, err := client.Get(ctx, "color")          // ErrNotFound when missing
err = client.Delete(ctx, "color")
pairs, err := client.Scan(ctx, "{shop}order/", 100) // prefix scan inside one shard

err = client.Update(ctx, func(txn *client.Txn) error {
    balance, err := txn.Get("{bank}alice")
    ...
    return txn.Put("{bank}alice", newBalance)
})                                               // commits; retries on a write conflict

snapshot, err := client.Snapshot(ctx, "{shop}") // every pair of the shard as of one point
err = client.Follow(ctx, "{shop}", fromPosition, handler) // calls handler.Apply per event, resyncs when trimmed
```

Calls take a `context.Context`. Keys are strings in the API (bytes in values).
`Update` takes an option for serializable isolation; the default is snapshot
isolation. `Update` retries only on a conflict abort, a bounded number of times,
and returns other errors as they are. Shards are named by any key in them (a
`{tag}` or a key), never by a shard number.

### `local`

```go
cluster, err := local.Start(ctx, local.Options{})  // 1 group of 3 replicas, no controller
defer cluster.Close()
client, err := client.Dial(cluster.Addresses())
```

It runs real servers on loopback ports: Raft over TCP, HTTP over TCP, storage
in a temporary directory removed on `Close`. `Options` holds the number of
replicas (default 3) and the data directory (default a temporary one); several
groups with a controller are future work. It
reuses the same wiring as `cmd/yad-server`, extracted into a function both call,
so the in-process cluster is the real server and not a second copy.

### Examples

Each example is one `main.go` of about 60–120 lines. It parses `-addr`, starts
a local cluster when that is empty, does its work, and prints what it shows
(for example: "1000 transfers, 37 retried on conflict, total still 10000").

### Order of work

1. `internal/wire`: move the JSON types; no behaviour change.
2. `internal/kvhttp`: move handlers, router, forwarding and the HTTP transports;
   kvraft exports what they need. Tests that run whole HTTP clusters move with
   the harness they use.
3. `client`: the public API over the internal HTTP client (see below).
4. `local`: extract the server wiring from `cmd/yad-server` and reuse it.
5. `examples/`: the four programs, each run in CI against a local cluster.
6. README "Try it" points at the examples.

## Decisions after review (the author's calls)

- **One HTTP client underneath.** Today's `kvraft.RemoteStore` (retries, leader
  memory, paging, raw feed reads, read modes, test knobs such as `retryFor` and
  `dropCutRanges`) moves to `internal/kvhttp` unchanged and stays the client the
  tests, `deploy/e2e` and `cmd/yad` use. The public `client` is a thin wrapper
  over it that exposes only the API above. No retry logic is written twice, and
  no test hook appears in the public API.
- **The CLI does not move onto `client`.** `cmd/yad` is an operator tool: shard
  numbers, read modes, raw feed reads and the local engines stay. It switches
  its import from `kvraft` to `kvhttp`, and every flag keeps working.
- **`Follow` and `Snapshot` hand off by position.**
  `Snapshot(ctx, shardKey)` returns `Snapshot{Position uint64; Pairs []Pair}`.
  `Follow(ctx, shardKey, from Position, view View)` where
  `type View interface { Reset(Snapshot) error; Apply(Change) error }`:
  `Reset` replaces the whole derived state (so keys deleted inside a trimmed gap
  disappear), and is called first when `from` is `client.FromSnapshot` and
  again whenever the feed has been trimmed past the view. `from` may also be a
  position returned by an earlier `Snapshot`. An option names the consumer for
  the server's lag metrics; it defaults to none.
- **`Scan` is a read-only snapshot transaction** over the existing `/txn/scan`,
  paged inside the client. It requires the prefix to start with a `{tag}` and
  returns `ErrNeedsTag` otherwise, because an untagged prefix hashes to one shard
  while its keys live in others: the result would be silently incomplete. `Txn`
  has `Get`, `Put`, `Delete` and `Scan`. No server endpoint is added.
- **`local` starts no controller for one group.** One group owns every shard,
  as `cmd/yad-server` already allows without `--controller`. Several groups,
  with a controller and an internal token `local` sets itself, are future work
  (the plan's optional Task 9, not built). `local` never
  includes S3, the snapshot archive or the backup admin endpoints.
- **Read modes stay out of the public client for now.** The default
  (ReadIndex, linearizable) is the right one for the examples; the other modes
  remain reachable through the CLI.

## What the builder decides

- Exact names of the exported kvraft methods, and of internal files.
- Which tests move to `kvhttp` and which stay, as long as none is dropped.
- How `local` picks free ports and how long `Start` waits for a leader.
- The retry limit and backoff in `Update`.
