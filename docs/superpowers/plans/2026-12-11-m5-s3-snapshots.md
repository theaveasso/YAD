# M5: S3 snapshots + restore via Floci — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [ ]`) syntax. Ledger: `.superpowers/sdd/2026-12-11-m5-s3-snapshots/progress.md`.

**Goal:** every node uploads each Raft snapshot it takes to S3 (Floci); a node that starts with an empty data dir downloads the newest snapshot from S3, installs it, and catches up from the leader through normal Raft. Demo: delete a pod and its disk, it comes back from S3 and serves every key.

**Architecture:** a hand-written S3 client (`internal/objectstore`, AWS Signature V4, PutObject/GetObject/ListObjectsV2), a snapshot archive on top of it (`internal/snapshotarchive`: object names, "newest snapshot", a background uploader with metrics), two Raft changes (`Snapshot` reports the term; `SeedFromSnapshot` writes a restored node's starting state, which keeps it from voting or campaigning until it has caught up with a live leader), a kvraft hook that hands each new snapshot to the uploader, and server flags. Infra passes the bucket, the in-cluster endpoint and the credentials (from `.env`, via a Kubernetes Secret) to the pods.

**Tech stack:** Go 1.27 standard library only; OpenTofu + Helm chart from M4; Floci 2.6.0.

**Spec:** `docs/superpowers/specs/2026-12-09-yad-design.md` (M5 row; "M5 restore scope"; "Floci + OpenTofu bootstrap").

**Execution mode (M5–M9):** Claude writes everything. TDD on every code step: watch the test fail, then pass.

## Decisions

| # | Decision | Why |
|---|---|---|
| 1 | S3 client by hand (SigV4) in `internal/objectstore`, no AWS SDK | Standard-library-only rule; three calls are small. Floci accepts unsigned and wrongly signed requests (checked: bad signature → 200), so correctness of signing is proven only by test vectors: three from the AWS SigV4 test suite (`awslabs/aws-c-auth`, `get-vanilla`, `get-vanilla-query-order-key-case`, `post-x-www-form-urlencoded`) and two S3-style requests captured from curl's independent `--aws-sigv4` implementation (path-style URL, port in Host, `x-amz-content-sha256`, encoded query). |
| 2 | Pods reach Floci at `http://floci:4566` (Floci attached to the `kind` Docker network, already done by `terraform_data.floci_network`). Host binding stays `127.0.0.1:4566`. | Proven before any code: a curl pod PUT/GET/LIST `yad-snapshots/probe/hello.txt` → 200/200/200. |
| 3 | Object layout `snapshots/node-<id>/<index, 20 digits>-<term>.snap`. Newest = list `snapshots/`, parse names, highest index (then term). Any node's snapshot can restore any node. | Same state machine everywhere; the newest snapshot across all nodes means the least catch-up. Zero-padding keeps names sorted. |
| 4 | Upload after each local snapshot on one background goroutine per node; a "latest wins" slot (a newer snapshot replaces one not yet uploaded). Failure → log + `yad_snapshot_uploads_total{outcome="error"}`; the next snapshot is the retry. Snapshots received from the leader (InstallSnapshot) are not uploaded (the leader's own were). | Never network I/O on the apply path or under the Raft lock. |
| 5 | No pruning of old objects in M5. | Simple; bucket is wiped by `make down`. Limit in the journal. |
| 6 | Restore runs only when the Raft persister has no state. Empty bucket → normal fresh start (every first `make up`). S3 unreachable or a broken object → log, start empty, catch up from the leader (Raft's InstallSnapshot still works). | A restore is an optimisation of catch-up, never a reason to crash-loop. |
| 7 | A restored node starts with `currentTerm = snapshot term`, `votedFor = none`, `commitIndex = lastApplied = snapshot index`, and a **durable** `WaitingForLeader` flag. While set it grants no votes (pre-vote or real) and never starts elections. It clears when an AppendEntries from a leader leaves the node with `commitIndex >= LeaderCommit` (it holds everything that leader had committed); at that moment it records `votedFor = that leader` for the current term so it cannot vote for anyone else in the term it may have voted in before the wipe. | A wiped node forgot its votes and possibly entries it acknowledged. Without the flag, it and a lagging node can elect a leader that lacks a committed entry (test `TestRestoredNodeDoesNotElectWithoutCommittedEntry`). Residual hole: a vote cast before the wipe in a term higher than the leader's term at catch-up; the real fix is rejoining under a new ID via a membership change (not built). Journal limit. |
| 8 | Credentials: `FLOCI_ACCESS_KEY_ID`/`FLOCI_SECRET_ACCESS_KEY` from `.env` → `TF_VAR_snapshot_access_key_id`/`TF_VAR_snapshot_secret_access_key` (exported in `scripts/floci-env.sh`, so `down.sh` has them too) → sensitive variables → `set_sensitive` into the YAD chart → Secret `yad-s3` → env `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`. Endpoint/bucket/region are plain values; the chart omits flags and Secret when `s3.bucket` is empty. A checksum annotation rolls the pods when the credentials change. | Security rules. No new `.env` keys needed. |
| 9 | Server flags `--s3-endpoint`, `--s3-bucket`, `--s3-region` (default `us-east-1`); credentials only from env. Archive disabled when `--s3-bucket` is empty (docker compose, unit tests). | Spec item 7. |
| 10 | Metrics: `yad_snapshot_uploads_total{outcome="ok"|"error"}`, `yad_snapshot_restored_index` (index of the S3 snapshot this process started from, 0 if none). Dashboard panel "Snapshot uploads / min" + "Restored from S3 (index)". | e2e and dashboard need an S3-specific signal. |
| 11 | Chart `maxRaftState` lowered from 1 MiB to 256 KiB. | The e2e must make every node snapshot with a few hundred writes. |

## Review focus

1. Restored node votes or campaigns before it has caught up → `TestRestoredNodeDoesNotElectWithoutCommittedEntry` (memnet: entry X committed by leader L + W only; W wiped and seeded from an older snapshot; L cut off; W and lagging C must elect nobody; after healing, X is on all three).
2. "Caught up" means really holding the leader's committed entries, not the early `Success` when entries fall inside the snapshot → unit test on the exit condition.
3. A crash during catch-up must keep the restriction → flag is in `persistentState`.
4. SigV4 byte-exactness → vectors (decision 1); the `httptest` fake S3 verifies every signature.
5. e2e passes only if S3 did the work → it asserts `yad_snapshot_restored_index > 0` on the recreated pod, a new PVC UID, and `yad_raft_last_applied` on that pod reaching the leader's commit index.

---

### Task 1: SigV4 signing

**Files:** create `internal/objectstore/signing.go`, `internal/objectstore/signing_test.go`.

**Interface:** `type Credentials struct{ AccessKeyID, SecretAccessKey string }`; `func signRequest(request *http.Request, credentials Credentials, region, service, payloadHash string, now time.Time)` sets `X-Amz-Date` and `Authorization`. Signed headers: `host` plus every header already in `request.Header` (the client puts `X-Amz-Content-Sha256` there before signing; the vector tests put `Content-Type`/`Content-Length` there). Canonical URI = `request.URL.EscapedPath()` (S3 single encoding), canonical query = keys and values URI-encoded (RFC 3986 unreserved), sorted.

- [ ] Step 1: tests with the five vectors (expected `Authorization` values verbatim).
- [ ] Step 2: FAIL (undefined). Step 3: implement. Step 4: PASS. Commit `feat(objectstore): AWS Signature V4 signing`.

### Task 2: S3 client

**Files:** create `internal/objectstore/client.go`, `internal/objectstore/fake_test.go` (fake S3 that checks every signature with the same credentials), `internal/objectstore/client_test.go`.

**Interface:** `New(Config{Endpoint, Region, Bucket string; Credentials Credentials}) *Client`; `Put(ctx, key, data) error`; `Get(ctx, key) ([]byte, error)` (`ErrNotFound` on 404); `List(ctx, prefix) ([]string, error)` (follows `IsTruncated`/`NextContinuationToken`). Path-style URLs `endpoint/bucket/key`.

- [ ] Tests: put/get round-trip; get missing → `ErrNotFound`; list with prefix across 3 pages (fake pages by 2); wrong secret → error (fake returns 403); server 500 → error. FAIL → implement → PASS. Commit `feat(objectstore): S3 client (Put, Get, List)`.

### Task 3: Raft — `Snapshot` reports the term; restored node waits for a leader

**Files:** modify `internal/raft/node.go`, `internal/kvraft/server.go` (caller), `internal/raft/harness_test.go` (caller); create `internal/raft/restore.go`, `internal/raft/restore_test.go`.

**Interface:** `func (node *Node) Snapshot(index int, data []byte) (term int, taken bool)`; `func SeedFromSnapshot(persister Persister, index, term int, data []byte) error` (refuses a persister that already has state); `persistentState.WaitingForLeader bool`.

- [ ] Step 1: tests: `TestSnapshotReportsTerm`; `TestSeedFromSnapshot` (NewNode after seeding: snapshotIndex/term, commitIndex, term, pending snapshot delivered); `TestSeedRefusesExistingState`; `TestRestoredNodeRefusesVotes` (pre-vote and real); `TestRestoredNodeDoesNotCampaign`; `TestRestoredNodeWaitsUntilCaughtUp` (AppendEntries with LeaderCommit beyond its log keeps the flag; one it holds clears it, sets votedFor to the leader, persists); `TestRestoredNodeKeepsWaitingAfterCrash`; `TestRestoredNodeDoesNotElectWithoutCommittedEntry` (memnet scenario).
- [ ] Step 2: FAIL. Step 3: implement. Step 4: PASS; raft package 3× with `-race`. Commit `feat(raft): seed a node from a snapshot; it waits for a leader before voting`.

### Task 4: Snapshot archive

**Files:** create `internal/snapshotarchive/archive.go`, `uploader.go`, `archive_test.go`, `uploader_test.go`.

**Interface:** `type ObjectStore interface{ Put; Get; List }`; `type Snapshot struct{ NodeID, Index, Term int; Data []byte }`; `New(store ObjectStore) *Archive`; `Archive.Upload(ctx, Snapshot) error`; `Archive.Newest(ctx) (Snapshot, bool, error)`; `objectKey(nodeID, index, term)` / `parseObjectKey`; `NewUploader(archive, nodeID) *Uploader`, `Offer(index, term, data)`, `Run(ctx)`, `WritePrometheus(writer)`.

- [ ] Tests: key format and parse (bad names skipped); newest across nodes (higher index wins, then term); empty → not found; uploader uploads offered snapshot, counts ok; failing store counts error and the next offer still uploads; latest-wins (offers while blocked → only newest uploaded after). FAIL → implement → PASS. Commit `feat(snapshotarchive): snapshots in S3, newest lookup, background uploader`.

### Task 5: kvraft hook + extra metrics

**Files:** modify `internal/kvraft/server.go`, `internal/kvraft/httpapi.go`; tests in `internal/kvraft/snapshot_hook_test.go`.

**Interface:** `ServerOptions.OnSnapshot func(index, term int, data []byte)` (called on the apply goroutine after a local snapshot; must not block); `ServerOptions.ExtraMetrics func(io.Writer)` (appended to `/metrics`).

- [ ] Tests: cluster with small MaxRaftStateBytes → OnSnapshot called with increasing indexes, data decodes; `/metrics` contains extra text. FAIL → implement → PASS. Commit `feat(kvraft): hand each new snapshot to a hook; extra metrics`.

### Task 6: Server flags, restore at startup

**Files:** modify `cmd/yad-server/main.go`; create `cmd/yad-server/archive.go` (build the archive from flags + env; `restoreIfEmpty`), `cmd/yad-server/archive_test.go`, extend `cluster_test.go` with `TestClusterWipedNodeRestoresFromS3` (fake S3 from `internal/objectstore/s3fake`, a small exported test server so the cmd test can use it).

- [ ] Tests: `restoreIfEmpty` seeds from the newest, skips when state exists, starts empty when bucket empty or store fails; the process-level test: 3 binaries + fake S3, low `--max-raft-state`, write 300 keys, wait for an object, kill node 1, wipe its dir, restart → its `/metrics` has `yad_snapshot_restored_index` > 0, `yad_raft_last_applied` reaches the leader's commit index, all keys readable. FAIL → implement → PASS. Commit `feat(server): S3 snapshot upload and restore flags`.

### Task 7: Infra

**Files:** `scripts/floci-env.sh`, `infra/main/variables.tf`, `infra/main/yad.tf`, `deploy/helm/yad/values.yaml`, `templates/statefulset.yaml`, new `templates/secret-s3.yaml`, `dashboards/yad.json`.

- [ ] Wire decision 8 and 9; dashboard panels; `tofu fmt`; `tofu validate`. Commit `infra: pods upload snapshots to S3 on Floci; credentials via a Secret`.

### Task 8: e2e

**Files:** `deploy/e2e/restore_test.go` (+ small helpers).

- [ ] `TestE2EWipedNodeRestoresFromS3`: write 400 keys (1 KiB values) through `localhost:8080`; wait until S3 (`127.0.0.1:4566`, credentials from env or `.env`) lists a snapshot; pick a follower; record its PVC UID; `kubectl delete pvc data-<pod> --wait=false`, `kubectl delete pod <pod>`; wait for the pod Ready (re-delete the pod if it is stuck Pending on the terminating claim); assert new PVC UID, `yad_snapshot_restored_index > 0`, `yad_raft_last_applied` ≥ leader's commit index; all keys readable via the pod. Commit.

### Task 9: Proof from zero

- [ ] `make down`, `make up` (time it), `go test -tags e2e -count=1 -v ./deploy/e2e` (all, including M4) → PASS; run the new test 3×. `tofu plan` → no changes. Delete the probe object.

### Task 10: Docs

- [ ] README M5 row + "Snapshots in S3" section; journal `docs/journal/ch-m5-s3-snapshots.md`; `docs/chapters.md` if it has a map row; post draft `D:\findingjob\theaveasso\_posts\2026-12-11-<slug>.md` (not committed). Push; CI green.
