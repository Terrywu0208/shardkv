# ADR 0002: Leader batching with a bounded window

Status: accepted.

## Context

One Paxos Phase 2 round per client command caps throughput at roughly
1/RTT per slot pipeline depth. Batching concurrent commands into a single
log entry amortises consensus across the batch, at the cost of an added
waiting delay for the first command in each batch.

## Decision

The leader's server layer collects commands for a configurable window
(default 2 ms, max 256 commands) and proposes them as one log entry.
Results are split back per command after apply.

## Measured consequences (benchmarks/BENCHMARKS.md §1)

- 64 clients: throughput 4,969 → 17,590 ops/s (3.5×), p99 60.9 → 7.1 ms.
- 8 clients: throughput *drops* 5,119 → 3,015 ops/s (−41%) — with too few
  concurrent arrivals the window mostly adds idle delay while batches stay
  small — yet p99 still improves (30.8 → 4.5 ms) because the unbatched path
  serialises proposals.

## Rationale

Batching is the single highest-leverage optimisation in the system and its
cost is bounded (window length) and configurable. The low-concurrency
regression is documented rather than hidden: it is the expected behaviour
of any fixed-window batcher, and an adaptive window (close the batch early
when the queue drains) is the known follow-up.
