# Benchmark results

All numbers below were produced by `cmd/bench` (YCSB-style workload, real TCP
RPC on loopback, clients in the same process) on a shared sandbox host
(~1.5 shared vCPUs, Go 1.23). They are single representative runs; repeated
runs vary by roughly ±10%. Absolute numbers on a dedicated multi-core host
will be higher — the *relative* before/after comparisons are the point.

Common setup unless noted: 3 replicas per group, 1000-key space, uniform key
distribution, 500 operations per client.

## 1. Leader batching (50% reads / 50% writes)

Batching packs commands that arrive within a 2 ms window into one Paxos log
entry, amortising Phase 2 over the batch.

| Clients | Batching | Throughput | p50 | p99 |
|--------:|----------|-----------:|----:|----:|
| 8  | off | 5,119 ops/s  | 0.92 ms | 30.8 ms |
| 8  | 2 ms | 3,015 ops/s | 2.54 ms | 4.5 ms |
| 32 | off | 5,445 ops/s  | 3.13 ms | 50.5 ms |
| 32 | 2 ms | **10,501 ops/s** | 2.95 ms | **5.2 ms** |
| 64 | off | 4,969 ops/s  | 6.86 ms | 60.9 ms |
| 64 | 2 ms | **17,590 ops/s** | 3.42 ms | **7.1 ms** |

Reading the trade-off honestly:

- At 64 clients batching gives **3.5× throughput** and an **8.6× lower p99**,
  because the leader stops paying one consensus round per command and the
  queueing collapse at high concurrency disappears.
- At 8 clients batching *hurts* throughput (−41%): there are not enough
  concurrent requests to fill a batch, so the window is pure added latency.
  Batching is a high-concurrency optimisation; the window should shrink (or
  flush early on the first waiter) when load is low.

## 2. Lease reads (95% reads / 5% writes, 32 clients, batching on)

With lease reads, the leader serves Gets from its applied state while its
lease (majority heartbeat contact) is valid, skipping the log entirely.

| Lease reads | Throughput | p50 | p99 |
|-------------|-----------:|----:|----:|
| off | 9,806 ops/s | 3.01 ms | 6.7 ms |
| on  | **42,785 ops/s** | **0.16 ms** | 5.8 ms |

**4.4× throughput** and a 19× lower median latency on a read-heavy workload.
Linearizability argument: while the lease is valid no other node can win an
election (a candidate needs a majority, and a majority recently acked this
leader's heartbeat), so no write can commit anywhere else; the leader's
applied state is therefore at least as fresh as any committed write.

## 3. Shard scaling (50/50, 32 clients, batching on)

| Groups | Throughput |
|-------:|-----------:|
| 1 | 9,532 ops/s |
| 2 | 10,318 ops/s |
| 4 | 9,535 ops/s |

Flat — and this is the honest result for this environment: every group runs
in one process on ~1.5 shared vCPUs, so the workload is CPU-saturated already
with a single group. Sharding removes a *per-group* bottleneck (one leader,
one log); it cannot create CPU. On multi-core or multi-host deployments
(`docker-compose.yml` runs groups as separate processes) the groups proceed
in parallel. Treat this table as "scalability is bounded by total CPU", not
as a scaling win.

## 4. Leader failover recovery

Measured in-process (kill the leader's node, time until the client's first
successful write through the new leader), 3 trials:

| Trial | Recovery time |
|------:|--------------:|
| 1 | 422 ms |
| 2 | 640 ms |
| 3 | 516 ms |

Consistent with the 300 ms election timeout plus jitter and one consensus
round for the first post-election write.

## 5. Open-loop load and coordinated omission

Sections 1–4 use a closed-loop harness: each client issues its next request
only after the previous one completes. That model silently throttles itself
when the system slows down — the classic coordinated-omission problem — so
its tail latencies are optimistic. The harness also supports an open-loop
mode (`-open-loop-rate`) that offers load at a fixed rate and measures
latency from each request's *intended* send time, queueing included.

Same workload as §1 (50/50, batching 2 ms, 16,000 ops), measured
2026-12-01 on the same host:

| Mode | Offered load | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Closed-loop, 32 clients | self-paced (≈8.5k ops/s achieved) | 3.34 ms | 6.03 ms | 10.6 ms | — |
| Open-loop | 8,000 ops/s | 3.17 ms | 6.12 ms | 8.91 ms | 14.1 ms |
| Open-loop | 20,000 ops/s | 476 ms | 822 ms | 849 ms | 856 ms |

Readings: at 8k ops/s offered — just under the system's capacity — open-
and closed-loop agree, which cross-validates both harnesses. At 20k ops/s
offered, the system is saturated and requests queue for ~0.5 s; the
closed-loop harness *cannot show this* because it would simply slow its
own offering rate and keep reporting ~3 ms. Any latency claim for a loaded
system should therefore come from the open-loop numbers at a stated
offered rate.

## 6. Correctness evidence

- `go test ./...` — unit tests for the state machine (exactly-once dedup,
  transaction lock/vote/commit/abort semantics) and the linearizability
  checker, plus integration tests: replication, leader failover with data
  survival, crashed-node restart and WAL catch-up, cross-shard Swap /
  MultiPut / MultiGet, log compaction with restart recovery, follower
  catch-up via snapshot install, and metrics population.
- The linearizability integration test records a 36-operation concurrent
  history (appends + gets over 3 keys) and verifies it with the checker in
  `internal/checker`.
- The **chaos test** (`TestChaosLinearizability`) runs paced client traffic
  while a separate goroutine kills and restarts a replica every ~650 ms
  (asserted to fire at least twice, so the test cannot pass vacuously),
  then verifies the recorded history is linearizable and that all replicas
  converge to identical state.

## Reproducing

```sh
go run ./cmd/bench -clients 32 -ops 500 -read-ratio 0.5 -batch-window 2ms
go run ./cmd/bench -clients 32 -ops 500 -read-ratio 0.95 -batch-window 2ms -lease-reads
go run ./cmd/bench -clients 32 -ops 500 -batch-window 2ms -open-loop-rate 8000
go test ./...
```
