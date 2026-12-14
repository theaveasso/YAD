# Public client, in-process cluster and examples: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A public `client` and `local` package and four DDIA examples, with all server HTTP moved out of `internal/kvraft`.

**Architecture:** HTTP-coupled tests first become an external test package so the HTTP code can leave `kvraft` without import cycles; the HTTP code then moves to `internal/kvhttp`; the server wiring moves to `internal/datanode` so `cmd/yad-server` and `local` share it; `client` wraps `kvhttp.RemoteStore` behind its own small types.

**Tech Stack:** Go 1.27, standard library only.

**Spec:** `docs/superpowers/specs/2026-12-14-client-library-design.md`

## Global Constraints

- No change to the wire format, the Raft protocol, on-disk formats or any guarantee; every existing CLI flag keeps working.
- Each commit builds and passes `go test -race -short ./...`; at the end of each task the CI heavy tests pass too (`.github/workflows/ci.yml` lines 22–23).
- No test is dropped: `go test -list . ./...` gives the same names before and after each move (plus new ones).
- Descriptive names, no one-letter variables, minimal comments, one-line doc comments on exported names.
- The public API never shows `Command`, operations, shard numbers, config numbers or Raft terms. Shards are named by a key or `{tag}`.
- `local` never includes S3, the snapshot archive or backup admin endpoints.
- Deviation from the spec, decided here: no `internal/wire`. The review moved `RemoteStore` into `kvhttp`, so `client` imports `kvhttp` (allowed inside the module) and no shared wire package is needed. Task 1 updates the spec's layer table.

## Review Focus

1. A key with `/`, spaces, `%`, `{}` or non-ASCII must round-trip through `Put`/`Get`/`Delete` and scans (keys travel in URL paths). Test in Task 5.
2. A cancelled `ctx` must end a client call promptly with `ctx.Err()`, also while it is retrying through a leader change. Test in Task 5.
3. An `Update` callback that returns an error must commit nothing, return that error unchanged, and not retry. Test in Task 6.
4. A `View.Apply` or `View.Reset` that returns an error must stop `Follow` with that error. Test in Task 7.
5. Two `local.Start` calls in parallel (parallel tests, two examples) must not collide on ports or directories. Test in Task 4.

---

### Task 1: HTTP-coupled kvraft tests become package `kvraft_test`

`package kvraft` tests cannot import `kvhttp` once it exists (kvhttp imports kvraft: a cycle). An external test package in the same directory can.

**Files:**
- Modify (package clause → `kvraft_test`): `backup_test.go bank_test.go cdc_faults_test.go feed_http_test.go forward_test.go history_http_test.go metrics_test.go phantom_test.go protocol_test.go reads_http_test.go remote_history_test.go remote_test.go scan_test.go sharded_faults_test.go sharded_harness_test.go sharded_test.go snapshot_hook_test.go txn_http_test.go txn_sharded_test.go` in `internal/kvraft/`, plus any helper file they need from the other 29 test files (move the helper, or export it through `export_test.go`; never duplicate it).
- Create: `internal/kvraft/export_test.go` (package `kvraft`): the internals those tests reach, as test-only exports, e.g. `func (server *Server) StateForTest() *ServerState`, `var ApplyCommandForTest = applyCommand`, `var EncodeSnapshotForTest = encodeSnapshot`.
- Modify: `docs/superpowers/specs/2026-12-14-client-library-design.md` layer table: remove `internal/wire`, note `client` imports `kvhttp`.

**Interfaces:**
- Produces: the 19 files compile as `package kvraft_test` with `import . "github.com/theaveasso/YAD/internal/kvraft"` (the dot import keeps the move mechanical; unexported names go through `export_test.go` with a `ForTest` suffix).

- [ ] **Step 1:** Record the test names: `go test -list . ./internal/kvraft/ | sort > /tmp/kvraft-tests-before.txt`.
- [ ] **Step 2:** Change the package clauses and add the dot import; run `go vet ./internal/kvraft/`. Expected: errors naming every unexported identifier used.
- [ ] **Step 3:** Add each needed export to `export_test.go` and rename the use sites. Repeat Step 2 until vet is clean.
- [ ] **Step 4:** `go test -list . ./internal/kvraft/ | sort | diff /tmp/kvraft-tests-before.txt -`. Expected: no output.
- [ ] **Step 5:** `go test -race -short ./internal/kvraft/` and the CI kvraft heavy line. Expected: `ok`, all 5 heavy tests PASS.
- [ ] **Step 6:** Commit: `kvraft tests that run HTTP clusters become an external test package, ready for the HTTP code to leave kvraft`.

### Task 2: the HTTP client side moves to `internal/kvhttp`, with contexts

**Files:**
- Create: `internal/kvhttp/remote.go`, `feedclient.go`, `txnclient.go` (moved from `internal/kvraft/` with history: `git mv`), package `kvhttp`.
- Modify: every importer of `kvraft.RemoteStore`, `kvraft.RemoteTxn`, `kvraft.FeedHandler`: `cmd/yad/*.go`, `cmd/yad-server/*_test.go`, `deploy/e2e/*`, the `kvraft_test` files, `internal/txnworkload` if it uses them.
- Test: move `remote_test.go` to `internal/kvhttp/remote_test.go`; add `internal/kvhttp/context_test.go`.

**Interfaces:**
- Consumes: kvraft's exported types (`ChangeBatch`, `ChangeEvent`, `SnapshotPair`, `BeginResult`, `CommitOutcome`, `Isolation`, `KeyRange`, errors).
- Produces (later tasks rely on these exact names):
  - `func NewRemoteStore(addresses []string) *RemoteStore` (unchanged)
  - `func (store *RemoteStore) GetContext(ctx context.Context, key []byte) ([]byte, error)`, `PutContext(ctx, key, value []byte) error`, `DeleteContext(ctx, key []byte) error`, `BeginContext(ctx context.Context, key []byte, isolation kvraft.Isolation) (*RemoteTxn, error)`, `SnapshotShardContext(ctx context.Context, shard int) (uint64, []kvraft.SnapshotPair, error)`
  - `Get/Put/Delete/Begin/SnapshotShard` stay and call the `Context` variants with `context.Background()` (they satisfy `kv.Store` and keep the CLI unchanged).
  - `RemoteTxn` methods unchanged; it keeps the context it was begun with.
  - `FollowShard(ctx, shard, position, fromSnapshot, consumer, handler)` unchanged.

- [ ] **Step 1: Write the failing test** `TestCancelledContextEndsARetryingCall` in `context_test.go`: a `RemoteStore` pointed at a server that always answers 503 (`httptest`); `GetContext` with a context cancelled after 50 ms must return `errors.Is(err, context.Canceled)` within 500 ms.
- [ ] **Step 2:** Run `go test -run TestCancelledContext ./internal/kvhttp/`. Expected: FAIL (package or method missing).
- [ ] **Step 3:** `git mv` the three files; change `do(method, path, body)` to `do(ctx, method, path, body)` using `http.NewRequestWithContext`, and make its retry wait select on `ctx.Done()`; add the `Context` variants. Update importers.
- [ ] **Step 4:** Run the test, then `go test -race -short ./...` and the CI heavy lines. Expected: PASS, `ok` everywhere.
- [ ] **Step 5:** Commit: `the HTTP client moves to internal/kvhttp and takes a context`.

### Task 3: the HTTP server side moves to `internal/kvhttp`; kvraft drops `net/http`

**Files:**
- Move to `internal/kvhttp/` (`git mv`): `httpapi.go forward.go router.go shardtransport.go backuphttp.go feedhttp.go txnhttp.go`, and any helper only they use.
- Modify: `internal/kvraft/*.go`: export what the moved code needs (below); `cmd/yad-server/main.go` and `controller.go`, `internal/backup` if it names `BackupGroupClient`, the `kvraft_test` harness: `kvraft.NewHTTPHandler` → `kvhttp.NewHandler`, `kvraft.NewHTTPShardTransport` → `kvhttp.NewShardTransport`, `kvraft.NewBackupGroupClient` → `kvhttp.NewBackupGroupClient`.
- Test: `internal/kvraft/imports_test.go`.

**Interfaces:**
- Produces in `kvraft` (the router and handlers call only these):
  - `Execute(ctx, Command) ([]byte, error)`, `IsLeader() bool` (exist)
  - `func (server *Server) LeaderID() int`
  - `func (server *Server) ConfigNumber() int`
  - `func (server *Server) Serves(shard int) bool`
  - `func (server *Server) Status() Status` with `Status{Group, State string, Protocol, Incarnation string, ...}`: exactly the fields `/status` prints today
  - `func (server *Server) WriteMetrics(writer io.Writer)`: today's `writeReadMetrics`, `writeFeedMetrics`, `writeShardMetrics`, counters and `ExtraMetrics`, in today's order
  - `func (server *Server) ShardForTransfer(configNum, shard int) (ShardPayload, error)`, `func (server *Server) Submit(ctx, Command) ([]byte, error)`
  - `func (server *Server) InternalTokenValid(token string) bool` (takes the header value, not the request)
  - `func (server *Server) Options() ServerOptions` for `Controller`, `Group`, `unsafeLocalReads` → export as `UnsafeLocalReads` only if the router needs it
- Produces in `kvhttp`: `func NewHandler(server *kvraft.Server, selfID int, peerHTTP map[int]string) http.Handler`, `NewShardTransport(token string) *ShardTransport`, `NewBackupGroupClient(token string) *BackupGroupClient`.

- [ ] **Step 1: Write the failing test** `TestKvraftDoesNotImportNetHTTP` in `imports_test.go`: runs `go list -f '{{join .Imports " "}}' github.com/theaveasso/YAD/internal/kvraft` via `os/exec` and fails if the output contains `net/http`.
- [ ] **Step 2:** Run it. Expected: FAIL naming `net/http`.
- [ ] **Step 3:** Move the files, add the exports above, update importers, until `go vet ./...` is clean.
- [ ] **Step 4:** Run the test, `go test -race -short ./...`, the CI heavy lines and the test-name diff from Task 1 Step 4 across `./internal/kvraft/ ./internal/kvhttp/`. Expected: PASS, `ok`, no names lost.
- [ ] **Step 5:** Commit: `the server's HTTP layer moves to internal/kvhttp; kvraft is the state machine alone`.

### Task 4: `internal/datanode` and `local` with one group

**Files:**
- Create: `internal/datanode/datanode.go`; `local/local.go`, `local/local_test.go`.
- Modify: `cmd/yad-server/main.go` `run` uses `datanode.Start`.

**Interfaces:**
- Produces in `datanode`:
  ```go
  type Config struct {
      ID, Group         int
      RaftAddresses     map[int]string // every replica's advertised Raft address
      HTTPAddresses     map[int]string
      RaftListener      net.Listener
      DataDir           string
      Controller        []string       // empty: this group owns every shard
      InternalToken     string
      DefaultRead       string
      MinIsolation      kvraft.Isolation
      LeaseReads        bool
      MaxClockDrift     time.Duration
      MaxRaftStateBytes int
      Prepare           func(persister raft.Persister, options *kvraft.ServerOptions) error // S3 restore and uploads; nil in local
  }
  func Start(config Config) (*Node, error)   // opens LSM, persister, checks the snapshot, starts Raft and the server
  func (node *Node) Handler() http.Handler   // kvhttp.NewHandler
  func (node *Node) Close() error            // stops Raft, closes the server and the store
  ```
  `cmd/yad-server` keeps the archive, `markInitialisedWhenCommitted`, backup admin and `serveUntilSignal`, and passes its S3 work as `Prepare`.
- Produces in `local`:
  ```go
  type Options struct { Replicas int; DataDir string } // defaults 3 and a temporary directory
  func Start(ctx context.Context, options Options) (*Cluster, error) // returns once a leader answers a write
  func (cluster *Cluster) Addresses() string // comma-separated HTTP addresses, as client.Dial takes
  func (cluster *Cluster) Close() error      // shuts every node and removes a temporary DataDir
  ```
  Ports: listen on `127.0.0.1:0` for every Raft and HTTP listener before starting any node.

- [ ] **Step 1: Write the failing tests** in `local/local_test.go`: `TestStartServesAWrite` (Start, `kvhttp.NewRemoteStore` on `Addresses()`, put then get `"k"`→`"v"`, Close, the temporary directory no longer exists); `TestTwoClustersRunSideBySide` (two `Start` in parallel goroutines, a different value written to each, each reads its own).
- [ ] **Step 2:** `go test ./local/`. Expected: FAIL (package missing).
- [ ] **Step 3:** Extract `datanode.Start` from `cmd/yad-server/main.go:187-258`; make `run` call it; write `local`.
- [ ] **Step 4:** `go test -race ./local/ ./cmd/yad-server/` and the CI process-test line. Expected: PASS, the 6 process tests PASS.
- [ ] **Step 5:** Commit: `internal/datanode starts a data node for both yad-server and local; local.Start runs a real cluster in-process`.

### Task 5: `client`: Dial, Get, Put, Delete, Scan

**Files:** Create `client/client.go`, `client/errors.go`, `client/client_test.go`.

**Interfaces:**
- Consumes: `kvhttp.RemoteStore` `Context` methods (Task 2), `local.Start` (Task 4) in tests.
- Produces:
  ```go
  func Dial(addresses string) (*Client, error)  // comma-separated host:port; error when empty
  func (client *Client) Close() error
  func (client *Client) Get(ctx context.Context, key string) ([]byte, error) // ErrNotFound when missing
  func (client *Client) Put(ctx context.Context, key string, value []byte) error
  func (client *Client) Delete(ctx context.Context, key string) error
  type Pair struct { Key string; Value []byte }
  func (client *Client) Scan(ctx context.Context, prefix string, limit int) ([]Pair, error) // read-only snapshot txn, paged
  var ErrNotFound = errors.New("client: key not found")
  var ErrNeedsTag = errors.New("client: a scan prefix must start with a {tag}, or it would miss the shards its keys live in")
  ```
  `Scan` checks the prefix with the same tag rule the server's `ShardOf` uses.

- [ ] **Step 1: Write the failing tests** against one `local` cluster started in `TestMain`: `TestPutGetDelete` (`Get` after `Delete` returns `ErrNotFound`); `TestKeysWithAwkwardCharactersRoundTrip` (keys `"a/b"`, `"with space"`, `"100%"`, `"{x}y"`, `"ключ"`); `TestScanReturnsTheTaggedPrefixInOrder` (5 keys under `{shop}order/`, 1 under `{shop}user/`; `Scan(ctx, "{shop}order/", 10)` returns exactly the 5 in key order); `TestScanWithoutATagIsRefused` (`errors.Is(err, ErrNeedsTag)`); `TestCancelledContextReturnsPromptly` (cancelled ctx → `context.Canceled`).
- [ ] **Step 2:** `go test ./client/`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test -race ./client/`. Expected: PASS.
- [ ] **Step 5:** Commit: `client: a public Get, Put, Delete and Scan over the cluster's HTTP API`.

### Task 6: `client.Update`: transactions that retry on conflict

**Files:** Create `client/txn.go`, `client/txn_test.go`.

**Interfaces:**
- Produces:
  ```go
  type Txn struct { /* wraps *kvhttp.RemoteTxn */ }
  func (txn *Txn) Get(key string) ([]byte, error)          // ErrNotFound when missing
  func (txn *Txn) Put(key string, value []byte) error
  func (txn *Txn) Delete(key string) error
  func (txn *Txn) Scan(prefix string, limit int) ([]Pair, error)
  type UpdateOption func(*updateSettings)
  func Serializable() UpdateOption
  func (client *Client) Update(ctx context.Context, work func(txn *Txn) error, options ...UpdateOption) error
  var ErrConflict = errors.New("client: the transaction kept conflicting with others")
  ```
  `Update` begins in the shard of the first key the callback touches: begin lazily on the first `Txn` call. It retries only when the commit outcome is a conflict, at most 10 times with a backoff of 10 ms doubling to 200 ms, then returns `ErrConflict`. Keys of one `Update` must share a shard; a key in another shard returns the server's error as is.

- [ ] **Step 1: Write the failing tests**: `TestUpdateCommits`; `TestCallbackErrorCommitsNothingAndIsNotRetried` (callback puts then returns `errBoom`; `Update` returns `errBoom`, callback ran once, the key is absent); `TestConcurrentTransfersKeepTheTotal` (8 goroutines × 50 transfers between 4 `{bank}` accounts starting at 1000; the final sum is 4000); `TestSerializableRefusesWriteSkew` (two doctors on call under `Serializable()`: exactly one of two concurrent updates that each read both and clear one commits).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test -race ./client/`. Expected: PASS.
- [ ] **Step 5:** Commit: `client: Update runs a transaction and retries it on a write conflict`.

### Task 7: `client.Snapshot` and `client.Follow`

**Files:** Create `client/feed.go`, `client/feed_test.go`.

**Interfaces:**
- Produces:
  ```go
  type Position uint64
  const FromSnapshot Position = math.MaxUint64
  type Snapshot struct { Position Position; Pairs []Pair }
  type Write struct { Key string; Value []byte; Deleted bool }
  type Change struct { Position Position; Writes []Write }
  type View interface { Reset(snapshot Snapshot) error; Apply(change Change) error }
  type FollowOption func(*followSettings)
  func Consumer(name string) FollowOption
  func (client *Client) Snapshot(ctx context.Context, shardKey string) (Snapshot, error)
  func (client *Client) Follow(ctx context.Context, shardKey string, from Position, view View, options ...FollowOption) error
  ```
  `Follow` adapts `View` to `kvhttp.FollowShard`'s handler (decode base64 pairs, map events), returns `ctx.Err()` when cancelled and the view's error when it fails.

- [ ] **Step 1: Write the failing tests**: `TestSnapshotThenFollowSeesEveryLaterWrite` (put 3 keys, `Snapshot`, put 2 more and delete 1, `Follow` from the snapshot's position into a map view; within 5 s the view equals a `Scan` of the shard); `TestFollowFromSnapshotStartsWithReset`; `TestViewErrorStopsFollow` (`Apply` returns `errBoom` → `Follow` returns it).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test -race ./client/`. Expected: PASS.
- [ ] **Step 5:** Commit: `client: Snapshot and Follow, for batch jobs and derived views`.

### Task 8: the four examples, in CI, and the README

**Files:**
- Create: `examples/basics/main.go`, `examples/transactions/main.go`, `examples/batch/main.go`, `examples/stream/main.go`, `examples/examples_test.go`.
- Modify: `README.md` "Try it"; `docs/how-it-works.md` layout; `.github/workflows/ci.yml` (the `test` job already runs `./...`, so `examples_test.go` runs there).

**Interfaces:** each `main` parses `-addr` (comma-separated; empty starts `local.Start`), runs, prints its result, exits 0.

- What each prints (exact last line, which the test checks):
  - basics: `put, get, delete and scan: ok`
  - transactions: `<N> transfers, <R> retried on conflict, total still 4000`
  - batch: `orders per customer over a snapshot at position <P>: alice=<a> bob=<b> carol=<c>` (seed 30 orders under `{shop}order/<id>` with `customer` in the value; the counts must equal what was seeded)
  - stream: `the view matches the shard after <E> changes`

- [ ] **Step 1: Write the failing test** `TestEveryExampleRuns` in `examples/examples_test.go`: for each directory, `go run ./examples/<name>` with a 60 s timeout; exit 0 and the last line matches the pattern above.
- [ ] **Step 2:** `go test ./examples/`. Expected: FAIL.
- [ ] **Step 3:** Write the four programs, 60–120 lines each, top to bottom with no helper packages.
- [ ] **Step 4:** `go test ./examples/` and `go test -race -short ./...`. Expected: PASS.
- [ ] **Step 5:** README "Try it" gains `go run ./examples/transactions` (no Docker needed) above the compose lines; `docs/how-it-works.md` gets the new package table.
- [ ] **Step 6:** Commit: `examples: basics, transactions, batch and stream, each runnable with go run`.

### Task 9 (optional, last): `local` with several groups

**Files:** Create `internal/controllernode/controllernode.go` (extracted from `cmd/yad-server/controller.go` like Task 4); modify `local/local.go`.

**Interfaces:** `local.Options` gains `Groups int` (default 1). With more than one, `Start` starts a 3-replica controller, sets a random internal token, joins every group, and returns once the configuration lists them all.

- [ ] **Step 1: Write the failing test** `TestTwoGroupsShareTheShards` (`Groups: 2`; 50 keys under 50 different tags all readable; the controller's configuration names two groups).
- [ ] **Step 2–4:** fail, implement, pass with `-race`; CI process-test line passes.
- [ ] **Step 5:** Commit: `local can start several groups and a controller`.
