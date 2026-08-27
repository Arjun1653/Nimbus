# consensus/ — Layer 2: Raft Consensus

**Status: ⚪ not started. Do not begin until Phase 1 (`storage/`) is demoed and stable.**

## What this module will be

Self-implemented Raft (leader election, log replication, majority-write ack), replicating the
`storage.KV` from Layer 1 across 3+ nodes. Depends only on the `KV` interface from
`docs/INTERFACES.md` — must not depend on `storage/`'s internals. gRPC + Protobuf for inter-node
RPC (heartbeats, vote requests, log replication).

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `storage/` Phase 1 demo (WAL crash-recovery) has passed — see `docs/STATUS.md`.
3. Draft the L2→L3 interface in `docs/INTERFACES.md` (currently a placeholder) based on the real
   shape Raft ends up needing — then implement against it.
4. Resolve open decision #1 in `docs/STATUS.md` (minimal vs. full Raft) before starting — leaning
   minimal (leader election + log replication + basic recovery; snapshotting/membership changes
   as stretch).

## Requirements (SRS §3.2, FR-RAFT-1..5)

Replicate across 3+ nodes; elect/re-elect leader automatically; ack writes only after majority
replication; survive minority-node failure without data loss or split-brain; expose
leader/term/membership for the orchestrator and dashboard.

## Phase 2 demo target

3-node cluster, kill the current leader, show automatic re-election and continued availability.
