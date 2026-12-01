# ShardKV design

ShardKV is a sharded, linearizable key/value store written from scratch in
Go. Keys are hash-partitioned across replica groups; each group runs
Multi-Paxos over a replicated log; cross-shard transactions use two-phase
commit with the prepare/commit/abort steps themselves replicated through
each group's log.

```
client ──► shard router (FNV hash of key → shard → group)
             ├─ group 0: [paxos leader] [follower] [follower]  ─ WAL per node
             ├─ group 1: [paxos leader] [follower] [follower]
             └─ group N: ...
cross-shard txn: coordinator (client library) drives prepare → commit/abort
                 in every involved group, through their logs
```

## Consensus: Multi-Paxos per group

- Ballots are `(term, nodeID)` pairs packed into one integer. A candidate
  runs Phase 1 once per ballot; on winning it adopts, for every slot, the
  accepted value with the highest ballot, re-proposes adopted entries, fills
  gaps with no-ops, and then serves as stable leader running only Phase 2
  per new entry.
- An entry is **chosen** only when a majority has accepted it under the
  current ballot. The commit index advances contiguously over chosen slots
  only — never over entries that merely exist in the leader's log.
- Acceptors persist each accepted entry to a write-ahead log (flush + fsync)
  before acknowledging. On restart a node replays its WAL, rejoins as a
  follower, and the leader backfills any slots it missed (followers report
  their last contiguous slot in every heartbeat reply).
- Heartbeats double as commit propagation and leader leases.

## Exactly-once semantics

Every client command carries `(clientID, seq)`. The state machine caches the
last executed result per client and returns it for duplicate deliveries, so
client retries after a lost reply or a leader change never re-execute a
command (observable for non-idempotent `Append`).

## Performance features (measured in benchmarks/BENCHMARKS.md)

- **Leader batching.** Commands arriving within a configurable window
  (default 2 ms, max 256) are packed into one log entry. Big win under high
  concurrency, a loss at very low concurrency — see the benchmark notes.
- **Lease reads.** While the leader's lease is valid (a majority acked its
  heartbeat within the lease duration), it serves `Get` from its applied
  state without a log entry. Safe because a competing leader cannot be
  elected — and no write can commit — until the lease lapses.
- **Hash partitioning.** FNV-1a over the key, replacing naive key-suffix
  parsing; uniform and Zipfian workloads are both supported by the bench
  harness.

## Cross-shard transactions (2PC over Paxos)

Transaction types: `MultiPut`, `MultiGet`, `Swap` (atomic exchange of two
keys' values, either may be absent).

1. **Prepare** — each involved group applies a prepare command through its
   Paxos log: it locks the transaction's keys (no-wait: a conflicting lock
   is an immediate NO vote — no deadlock detection needed) and snapshots
   their current values. Because prepare is a log entry, locks and votes are
   replicated and survive leader changes in the group.
2. **Decision** — all YES: the coordinator computes final writes from the
   snapshots and sends **commit** commands (writes + deletes apply
   atomically in each group's log order, locks release). Any NO or error:
   **abort** commands release the locks. Prepare/commit/abort are all
   idempotent, so coordinator retries with the same transaction id are safe.
3. Single-key writes to a locked key are rejected by the state machine and
   retried by the client after the transaction resolves; reads of a locked
   key return the pre-transaction value (they linearize before the
   transaction).

Known limitation, stated plainly: the coordinator is the client library. If
a client crashes after preparing but before deciding, the transaction's
keys stay locked until an operator (or a future in-server coordinator with
a decision record in a group's log) aborts it. Moving coordination into a
replica group is the top roadmap item.

## What is deliberately not here (roadmap)

- Log compaction / snapshotting (the log grows unboundedly; the WAL replays
  in full on restart).
- Dynamic shard migration and load-aware rebalancing — shard assignment is
  static (hash mod N). Online transfer with exactly-once metadata handoff is
  designed but not yet implemented.
- In-server transaction coordinator (see above).
- Multi-host benchmark numbers (the compose file runs a real multi-process
  deployment; the published numbers are loopback, single-host).

## Provenance

The concepts (Paxos, sharding, 2PC, leases) come from the public literature
and from coursework in distributed systems at UW. This codebase is an
independent, clean-room implementation: no course code or framework is used,
and the design decisions documented above (batching policy, no-wait locking,
client-side coordination, backfill protocol) are this project's own.
