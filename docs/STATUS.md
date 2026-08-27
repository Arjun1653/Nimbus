# Status

Last updated: 2026-08-28 — Phase 1 storage-engine implementation in progress.

## Milestone tracker

| Phase | Layer | Status | Demo criteria |
|---|---|---|---|
| 1 | Storage engine | 🟡 In progress | Benchmark reads/writes; kill process mid-write, show WAL recovery on restart |
| 2 | Consensus (Raft) | 🔴 Not started | 3-node cluster, kill the leader, show automatic re-election |
| 3 | Orchestrator | 🔴 Not started | Deploy containers across nodes, kill a node, show rescheduling |
| 4 | Observability | 🔴 Not started | Live dashboard showing metrics during the Phase 3 failure scenario |
| 5 | AI ops agent | 🔴 Not started | Full kill-a-node scenario, narrated end-to-end by the agent's incident log |

🔴 not started · 🟡 in progress · 🟢 done and demoed

## Current focus

**Phase 1 — Storage engine** (`storage/`). Nothing else should be worked on yet — see
`AGENTS.md` for why (strict dependency order).

Immediate next steps:
1. Add and run a point-read/write benchmark and document the measured numbers.
2. Write the crash-recovery demo: interrupt a write, restart, replay WAL, and verify state.
3. Decide whether the Phase 1 demo criteria are satisfied before starting Phase 2.

Completed implementation work:
- The `KV` interface, WAL, in-memory B-tree, and `Get/Put/Delete/RangeScan` wiring are complete.
- The storage test suite passes with Go 1.26.7.
- Benchmark on a 13th Gen Intel Core i5-13420H / Windows amd64: `Put` 82.2 µs/op and `Get`
   131.9 ns/op with `-benchtime=2s -benchmem`.

Benchmark targets remain open because NFR 5.1 leaves the exact target open until profiled.

Current implementation: custom B-tree index + checksummed WAL with fsync per mutation and replay
on open. The storage test suite passes with Go 1.26.7. Remaining work is the benchmark and the
crash-recovery demo.

## Decisions log

*(Append here whenever an open decision from the SRS §10 gets resolved — include date, what was
decided, and why.)*

- 2026-08-20 — Repo structure decided: single monorepo, one Go module per layer folder, contracts
  frozen in `docs/INTERFACES.md` one phase ahead of implementation (not all five drafted upfront).

## Open decisions (from SRS §10, unresolved)

1. **Raft implementation depth** — minimal (leader election + log replication + basic recovery)
   vs. full (+ log compaction/snapshotting, membership changes). Leaning minimal first. Resolve
   before Phase 2 starts.
2. **Observability storage** — reuse L1's storage engine for metrics/logs vs. fall back to a
   dedicated time-series library if L1 doesn't perform well for that access pattern. Resolve
   during/after Phase 4 profiling.
