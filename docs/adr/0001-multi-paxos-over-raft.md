# ADR 0001: Multi-Paxos instead of Raft

Status: accepted.

## Context

The replicated log is the heart of the system. Raft is the more common
choice in new projects and has a single canonical description; Multi-Paxos
requires assembling the protocol from the Paxos paper plus the "Paxos Made
Live" / "Paxos Made Moderately Complex" accounts of how to make it
practical (stable leader, Phase 1 once per ballot, gap filling, commit
propagation by heartbeat).

## Decision

Implement Multi-Paxos.

## Rationale

- The interesting engineering is identical either way (election, log
  matching, commitment, recovery); Paxos exposes it with fewer prescribed
  structures, which forces — and demonstrates — first-principles reasoning
  about ballots, adoption, and quorum intersection.
- Ballot-based leadership makes the lease and the batching design natural:
  both hang off the same "stable leader for ballot b" notion.
- The author had prior coursework exposure to Paxos failure modes
  (duelling proposers, gap deadlocks), and this project is partly a vehicle
  for turning that into verified, tested behaviour.

## Consequences

- No ready-made specification to copy behaviour from; correctness rests on
  the linearizability checker and the chaos suite instead.
- Interviewers from Raft shops will ask "why not Raft" — this ADR is the
  answer, and the trade-off is real: Raft would have been faster to get
  right.
