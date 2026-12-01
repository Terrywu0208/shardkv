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
  the live system are verified in tests.

Full numbers, methodology and honest caveats: [benchmarks/BENCHMARKS.md](benchmarks/BENCHMARKS.md).
Design and trade-offs: [docs/DESIGN.md](docs/DESIGN.md).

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
  -peers 127.0.0.1:24001,127.0.0.1:24002,127.0.0.1:24003 -data /tmp/skv0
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
| `internal/cluster` | Wiring used by tests, bench and compose to assemble groups |
| `cmd/node`, `cmd/bench` | Replica process and YCSB-style benchmark harness |

## Status and roadmap

Working: consensus, failover, persistence/recovery, batching, lease reads,
static hash sharding, cross-shard 2PC, linearizability verification.

Roadmap (see DESIGN.md): log compaction/snapshotting, dynamic shard
migration with load-aware rebalancing, in-server transaction coordinator,
multi-host benchmarks.

## Provenance

Concepts from the public literature (Paxos, Spanner-style leases, 2PC) and
UW distributed-systems coursework; this is an independent clean-room
implementation — no course code or framework is used.
