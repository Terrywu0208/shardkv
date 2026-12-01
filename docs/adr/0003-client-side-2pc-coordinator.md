# ADR 0003: Client-side 2PC coordinator (known limitation)

Status: accepted, with a documented limitation.

## Context

Cross-shard transactions need a coordinator that drives prepare, records
the decision, and drives commit/abort. The coordinator can live in the
client library or inside a replica group (as in Spanner/CockroachDB, where
the decision is itself replicated state).

## Decision

The coordinator lives in the shard client library. Prepare, decision and
apply steps are still replicated through each participating group's Paxos
log, so a *completed* decision is durable; the coordinator is only the
driver.

## Consequences

- Simpler: no extra replicated service, no coordinator election.
- Limitation: if the client process crashes after prepare but before the
  decision, the transaction's keys remain locked until an operator aborts
  or the transaction is retried. There is no participant-side timeout,
  because a unilateral timeout could break atomicity if the decision was
  in fact commit.
- The production-grade fix is known and scoped: move the decision record
  into the smallest participating group's log and let any replica drive
  recovery of in-doubt transactions. It is the top roadmap item in
  DESIGN.md, deliberately not built yet: depth of verification on the
  current design was prioritised over breadth.
