# M6: Chaos Mesh + the checker against the cluster — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline). Steps use checkbox (`- [ ]`) syntax. Ledger: `.superpowers/sdd/2026-12-11-m6-chaos-mesh/progress.md`.

**Goal:** Chaos Mesh runs in the kind cluster and kills (and, if the WSL2 kernel allows it, partitions and delays) YAD pods on a schedule, while a history-recording client hammers `localhost:8080` and the linearizability checker proves the history is correct. Prometheus shows one leader per term, terms that only go up, and requests that keep flowing. Demo: a Grafana GIF while chaos kills leaders.

**Architecture:** two fixes first (a Raft transport that drops a dead cached connection on timeout; request metrics that count each client request once). Then Chaos Mesh via an OpenTofu `helm_release` with its images preloaded, chaos experiments as YAML in `deploy/chaos/` started and stopped by `scripts/chaos.sh` (make targets), a leader-kill that finds the leader and applies a PodChaos naming it, a recorder + random KV workload in `internal/linearizability` (no build tag, so CI runs it against the in-process HTTP cluster), and an e2e test that runs the workload under chaos, checks the history, and checks Prometheus's view of the same minute.

**Tech stack:** Go 1.27 standard library; OpenTofu + `helm_release`; Chaos Mesh chart 2.8.9 (images `cr.chaos-mesh.dev/chaos-mesh/chaos-mesh:v2.8.9`, `chaos-daemon:v2.8.9`).

**Spec:** M6 row ("Dashboard stays correct while chaos kills leaders", DDIA ch 8); "Fault injection fallback"; testing strategy (checker against the kind cluster under Chaos Mesh).

## Decisions

| # | Decision | Why |
|---|---|---|
| 1 | `RPCTransport.call` forgets (closes) the cached client on a timeout as well as on an error. | A peer that vanishes without a FIN/RST (pod killed, packets dropped) leaves a connection every later call waits on until TCP gives up. Cost: a timeout also fails other in-flight calls to that peer (shared `rpc.Client`) and the next call pays a TCP handshake inside its 100 ms budget. Fine in-cluster (< 1 ms RTT). |
| 2 | **A client request is recorded by the node the client talked to**, with the final outcome and the full latency the client saw (forward hop included). A node receiving a forwarded request (`X-YAD-Forwarded`) does not record it. Forward outcomes come from the leader's status code (204/200 → `ok`, 404 → `not_found`, 503 → `timeout`, …); leader unreachable → `forward_failed`; client gone → `cancelled` (also for a local `context.Canceled`, no longer `error`). A PUT whose body can't be read → `bad_request`, timed from the start. | Counts once, latency is what clients feel, no dashboard filter to forget. Alternative (follower records `forwarded`, excluded from histogram and panel) loses the hop latency and needs every query to filter. Cost if wrong: per-pod request panels show entry pods, not the leader. |
| 3 | Chaos Mesh 2.8.9 through `helm_release` in namespace `chaos-mesh`; `chaosDaemon.runtime=containerd`, `socketPath=/run/containerd/containerd.sock` (kind nodes run containerd 2.3.4, socket checked); `controllerManager.replicaCount=1`; `dashboard.create=false`; `dnsServer.create=false`. | 8 GB Docker. No dashboard = nothing new listening, no login to manage; experiments are YAML in git anyway. |
| 4 | Images in `infra/main/chaos-images.txt`; `up.sh` pulls every `infra/main/*-images.txt`; `terraform_data.preload_chaos_images` loads them into kind; the chaos release depends on it. | Same pattern as the monitoring images. |
| 5 | Every experiment selects only `namespace: default` + `app.kubernetes.io/name: yad`. Network faults target yad↔yad traffic only (`target` = the yad pods), so the NodePort client and Prometheus still reach every pod. | A random kill must never hit Prometheus/Grafana; the dashboard must keep seeing the cluster it judges. |
| 6 | Experiments (`deploy/chaos/`): `pod-kill.yaml` (Schedule, one random yad pod every 25 s, `concurrencyPolicy: Forbid`), `network-partition.yaml` (one random pod cut off from the others for 8 s every 30 s), `network-delay.yaml` (one random pod, 20 ms ± 10 ms for 10 s every 40 s). Leader kill: `scripts/chaos.sh kill-leader` finds the leader via `/status` and applies a one-shot PodChaos naming it (Chaos Mesh can't select "the Raft leader"). `make chaos-start` / `chaos-stop` / `chaos-kill-leader`. Network manifests only if step "probe" proves they work. | Kill interval > pod recovery (~8 s), so quorum normally survives. Delay stays well under the 100 ms AppendEntries timeout; a bigger delay would only measure the timeout, not the system. |
| 7 | `internal/linearizability`: `Recorder` (moved from the kvraft test) and `RunKVWorkload(ctx, clientNumber, client KVClient, keys, recorder)` where `KVClient` is `Get/Put/Delete` on `[]byte`. Write error → `UnknownReturn` (may have happened, at any time after the call); read error other than not-found → dropped. **One `RemoteStore` per client goroutine.** | No build tag, no kvraft import: CI runs the same workload against the in-process HTTP cluster, including the negative control (`unsafeLocalReads` must be caught). One store per goroutine because dedup is `Sequence <= lastSequence[client]`: two goroutines sharing a client ID could have 6 applied before 5, and 5 would be acknowledged but dropped. |
| 8 | e2e `TestE2ELinearizableUnderChaos`: clean leftovers, apply the schedules, kill the leader every 20 s, 6 clients, 30 keys, ~10 ms pause between operations, 60 s; stop chaos, wait for rollout + one leader; check (timeout 2 min). Only `Ok` passes (`Unknown` fails). It also asserts chaos really happened (≥ 2 leader kills, term rose, pod UIDs changed) and an operation-count floor. | M5 lesson: the test must fail if the faults did nothing. |
| 9 | Dashboard correctness: the same e2e queries Prometheus (`127.0.0.1:9090`, `query_range`, 5 s step) for the chaos window: at each step at most one leader per term; never two consecutive steps with more than one leader; per-pod term never decreases; ok-request rate > 0 at every step after the first 30 s. New panel "Leaders in the newest term". | A killed leader's last sample can linger one step; two leaders in the *same* term would be a real bug. |
| 10 | GIF: copy of the M4 recorder adapted to start chaos + a load generator, ~75 frames at 1 fps, ffmpeg to GIF. | Requests panel needs load. |

## Tasks

### Task 1: transport forgets a dead connection on timeout
**Files:** `internal/raft/rpctransport.go`, new `internal/raft/rpctransport_test.go`.
- [ ] Test `TestRPCTransportRecoversFromSilentPeer`: one listener; first accepted connection is held and never answered, later ones get `rpc.ServeConn`. First call times out; the next calls (each 100 ms timeout) must succeed within 3 tries. FAIL → fix → PASS. Commit `fix(raft): drop a cached RPC client when a call times out`.

### Task 2: request metrics count each request once
**Files:** `internal/kvraft/httpapi.go`, new `internal/kvraft/forward.go` (forwarding + outcome mapping), `internal/kvraft/metrics_test.go`, `dashboards/yad.json`.
- [ ] Tests: follower-received PUT → follower `ok` 1 + latency count 1, leader nothing; leader unreachable → follower `forward_failed`; cancelled request → `cancelled`; broken PUT body → `bad_request`. FAIL → implement → PASS. Commit `fix(kvraft): count each client request once, on the node the client called`.

### Task 3: recorder + workload in `internal/linearizability`
**Files:** new `internal/linearizability/recorder.go`, `workload.go`, tests; `internal/kvraft/linearizable_test.go` uses them; new `internal/kvraft/remote_history_test.go` (RemoteStore per client against the HTTP cluster with a crash/partition → `Ok`; negative control with `unsafeLocalReads` → `Illegal` at least once in 5 tries).
- [ ] FAIL → implement → PASS. Commit `feat(linearizability): history recorder and a random KV workload any client can run`.

### Task 4: Chaos Mesh install + probe (decision gate)
**Files:** `infra/main/chaos.tf`, `infra/main/chaos-values.yaml`, `infra/main/chaos-images.txt`, `infra/main/cluster.tf`, `scripts/up.sh`.
- [ ] `tofu fmt`/`validate`; `make up`; chaos pods Running on every node.
- [ ] Probe by hand: PodChaos kill; NetworkChaos partition (wget from another pod times out, NodePort still answers); NetworkChaos delay (measured RTT). Record in the ledger. Commit `infra: Chaos Mesh 2.8.9 via OpenTofu, images preloaded`.

### Task 5: experiments as code
**Files:** `deploy/chaos/*.yaml`, `scripts/chaos.sh`, `Makefile`.
- [ ] `make chaos-start`, watch kills/partitions happen (`kubectl get schedule,podchaos,networkchaos`), `make chaos-stop` leaves nothing. Commit `chaos: pod-kill, partition and delay schedules; leader kill`.

### Task 6: e2e under chaos + dashboard check
**Files:** `deploy/e2e/chaos_test.go`, `deploy/e2e/prometheus_test.go`; dashboard panel.
- [ ] Run 3×; record numbers. Commit `e2e: linearizable under Chaos Mesh; Prometheus agrees`.

### Task 7: GIF
- [ ] Adapted recorder in scratchpad; GIF to `docs/images/chaos-leader-kills.gif` + `D:\findingjob\theaveasso\assets\yad\`.

### Task 8: proof from zero
- [ ] `make down`, `make up` (timed), `go vet -tags e2e ./deploy/e2e`, `go test -tags e2e -count=1 -v -timeout 30m ./deploy/e2e` → all PASS; `tofu plan` → No changes.

### Task 9: docs
- [ ] README M6 row + "Chaos" section; journal `docs/journal/ch-m6-chaos-mesh.md`; post draft (not committed). Push; CI green.
