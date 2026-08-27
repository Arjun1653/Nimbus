# Status

Last updated: 2026-08-28 — Phase 1 storage-engine complete.

## Milestone tracker

| Phase | Layer | Status | Demo criteria |
|---|---|---|---|
| 1 | Storage engine | 🟢 Done and demoed | Benchmark reads/writes; kill process mid-write, show WAL recovery on restart |
| 2 | Consensus (Raft) | 🔴 Not started | 3-node cluster, kill the leader, show automatic re-election |
| 3 | Orchestrator | 🔴 Not started | Deploy containers across nodes, kill a node, show rescheduling |
| 4 | Observability | 🔴 Not started | Live dashboard showing metrics during the Phase 3 failure scenario |
| 5 | AI ops agent | 🔴 Not started | Full kill-a-node scenario, narrated end-to-end by the agent's incident log |

🔴 not started · 🟡 in progress · 🟢 done and demoed

## Current focus

**Phase 2 — Consensus** is now the next focus. Phase 1's storage implementation and demos are
complete; see `AGENTS.md` for the strict dependency order.

Immediate next steps:
1. Resolve the Raft implementation-depth decision before planning Phase 2.

Completed implementation work:
- The `KV` interface, WAL, in-memory B-tree, and `Get/Put/Delete/RangeScan` wiring are complete.
- The storage test suite passes with Go 1.26.7.
- Benchmark on a 13th Gen Intel Core i5-13420H / Windows amd64: `Put` 82.2 µs/op and `Get`
   131.9 ns/op with `-benchtime=2s -benchmem`.

Current implementation: custom B-tree index + checksummed WAL with fsync per mutation and replay
on open. The storage test suite, benchmarks, and crash-recovery demo pass with Go 1.26.7.

Code review also verified the WAL failure path: partial or unsynced mutations are rolled back
before another write is accepted, and the store closes if rollback cannot be guaranteed.

Crash-recovery demo verification on Windows: the writer was force-terminated after durable writes,
then reopened successfully with `seq=24` and `records=24` from a 1,591-byte WAL.

## Decisions log

*(Append here whenever an open decision from the SRS §10 gets resolved — include date, what was
decided, and why.)*

- 2026-08-20 — Repo structure decided: single monorepo, one Go module per layer folder, contracts
  frozen in `docs/INTERFACES.md` one phase ahead of implementation (not all five drafted upfront).
- 2026-08-28 — Phase 1 accepted: storage tests pass, benchmarks are recorded, and the abrupt
   termination/WAL recovery demo was verified on Windows.

## Open decisions (from SRS §10, unresolved)

1. **Raft implementation depth** — minimal (leader election + log replication + basic recovery)
   vs. full (+ log compaction/snapshotting, membership changes). Leaning minimal first. Resolve
   before Phase 2 starts.
2. **Observability storage** — reuse L1's storage engine for metrics/logs vs. fall back to a
   dedicated time-series library if L1 doesn't perform well for that access pattern. Resolve
   during/after Phase 4 profiling.
