# ShardKV

A sharded, linearizable key/value store built from scratch in Go —
Multi-Paxos replication per shard group, two-phase-commit cross-shard
transactions, and a benchmark-driven performance story.

## Highlights

- **Multi-Paxos replicated log** per group: stable leader, ballot-based
  election, WAL persistence, gap backfill for restarted nodes. Leader
  failover restores writes in ~0.5 s (measured).
- **Exactly-once client semantics** via `(clientID, seq)` deduplication in
  the state machine — retries never re-execute, even for `Append`.
- **Leader batching**: packing concurrent commands into one log entry raised
  throughput **3.5× (5.0k → 17.6k ops/s)** and cut p99 latency **8.6×
  (61 ms → 7 ms)** at 64 clients.
- **Lease-based linearizable reads**: **4.4× throughput (9.8k → 42.8k
  ops/s)** on a 95%-read workload.
- **Cross-shard transactions** (`MultiPut`, `MultiGet`, atomic `Swap`) via
  two-phase commit whose prepare/commit/abort steps are replicated through
  each group's Paxos log.
- **Linearizability checker** included; concurrent histories recorded from
  the live system are verified in tests — including under a **chaos suite**
  that kills and restarts replicas while traffic is running.
- **Log compaction / snapshotting**: applied state is snapshotted and the
  WAL truncated periodically; a follower that falls behind the compaction
  point catches up by installing the leader's snapshot, not by replay.
- **Operability**: every replica exposes Prometheus-format metrics
  (`/metrics`) and a health endpoint; the benchmark harness supports
  **open-loop** load generation so tail latency is measured without
  coordinated omission.

Full numbers, methodology and honest caveats: [benchmarks/BENCHMARKS.md](benchmarks/BENCHMARKS.md).
Design and trade-offs: [docs/DESIGN.md](docs/DESIGN.md).

## Architecture

```mermaid
flowchart LR
    C[Client library<br/>leader discovery, retries,<br/>exactly-once seq] -->|KV RPC| L
    C -->|shard routing + 2PC| S
    subgraph G1[Replica group 1 - shards by FNV hash]
        L[Leader<br/>batching, lease reads] -->|Paxos Phase 2 + commit| F1[Follower]
        L -->|Paxos Phase 2 + commit| F2[Follower]
    end
    subgraph G2[Replica group 2]
        L2[Leader] --> F3[Follower]
        L2 --> F4[Follower]
    end
    S[Shard client<br/>2PC coordinator] --> G1
    S --> G2
    L --> W[(WAL + snapshots<br/>per replica)]
```

## Guarantees

- **Linearizable** single-key `Get`/`Put`/`Append` (lease reads included —
  a lease holder is the only possible leader until its lease expires).
- **Exactly-once** execution per `(clientID, seq)`, including across leader
  failovers and client retries.
- **Durability**: an entry is acknowledged only after a majority has it in
  its fsynced WAL (or in a snapshot covering it).
- **Atomic cross-shard transactions** for `MultiPut`/`MultiGet`/`Swap`:
  all-or-nothing via 2PC with the decision replicated in each group's log.
- **Availability**: a group serves while any majority of its replicas is up.

## Failure modes

| Failure | Behaviour |
|---|---|
| Leader crash | Followers elect a new leader after a jittered timeout; writes resume in ~0.5 s (measured); in-flight client retries reuse the same seq, so no duplicate execution |
| Follower crash + restart | Replays snapshot + WAL tail, then backfills any gaps from the leader; if the gap was compacted away, the leader pushes its snapshot (`InstallSnapshot`) |
| Replica falls behind compaction, then wins an election | It must not lead with a state machine missing compacted entries: candidates abdicate when a peer reports a higher snapshot point, catch up via `InstallSnapshot`, and may lead afterwards |
| Client crash mid-transaction (after prepare) | Prepared keys stay locked until the transaction is aborted/retried — a known limitation of the client-side coordinator; the fix (in-server coordinator) is on the roadmap |
| Majority loss in a group | That group stops serving (safety over availability); other groups are unaffected |
| Disk loss on a minority | Rejoin via snapshot install from the leader |

## Quick start

```sh
# run the test suite (unit + failover + cross-shard + linearizability)
go test ./...

# benchmark: in-process 3-node group over loopback TCP
go run ./cmd/bench -clients 32 -ops 500 -read-ratio 0.5 -batch-window 2ms
go run ./cmd/bench -clients 32 -ops 500 -read-ratio 0.95 -batch-window 2ms -lease-reads

# or run a real multi-process group
docker compose up --build
```

Single node by hand:

```sh
go run ./cmd/node -id 0 -addr 127.0.0.1:24001 \
  -peers 127.0.0.1:24001,127.0.0.1:24002,127.0.0.1:24003 -data /tmp/skv0 \
  -metrics-addr 127.0.0.1:9100
curl 127.0.0.1:9100/metrics   # Prometheus exposition: ops, elections, applied index, snapshots
curl 127.0.0.1:9100/healthz
```

Open-loop benchmark (fixed offered rate; latency measured from intended
send time — see BENCHMARKS.md §5 for why this matters):

```sh
go run ./cmd/bench -clients 32 -ops 500 -batch-window 2ms -open-loop-rate 8000
```

## Layout

| Path | What |
|------|------|
| `internal/paxos` | Multi-Paxos consensus: election, replication, commit, backfill, WAL recovery |
| `internal/kv` | Deterministic state machine: KV ops, exactly-once sessions, txn locks/votes |
| `internal/server` | Client-facing RPC service: batching queue, lease-read fast path |
| `internal/client` | Group client: leader discovery, redirects, retries with stable seq |
| `internal/shard` | Hash routing across groups + 2PC coordinator (MultiPut/MultiGet/Swap) |
| `internal/checker` | Linearizability checker for recorded histories |
| `internal/wal` | Append-only WAL with fsync, plus snapshot persistence/truncation |
| `internal/metrics` | Prometheus-format counters/gauges and HTTP exposition |
| `internal/cluster` | Wiring used by tests, bench and compose to assemble groups |
| `cmd/node`, `cmd/bench` | Replica process and YCSB-style benchmark harness (closed- and open-loop) |

## Status and roadmap

Working: consensus, failover, persistence/recovery, batching, lease reads,
log compaction/snapshotting with snapshot-based follower catch-up, static
hash sharding, cross-shard 2PC, linearizability verification (including a
chaos suite), Prometheus metrics, CI (`go vet` + race-enabled tests).

Roadmap (see DESIGN.md): dynamic shard migration with load-aware
rebalancing, in-server transaction coordinator, cluster membership changes,
multi-host benchmarks.

## Provenance

Concepts from the public literature (Paxos, Spanner-style leases, 2PC) and
UW distributed-systems coursework; this is an independent clean-room
implementation — no course code or framework is used.
