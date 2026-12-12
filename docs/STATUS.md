# Status

Last updated: 2026-12-12 — Phase 2 consensus implemented and demoed on Windows.

## Milestone tracker

| Phase | Layer | Status | Demo criteria |
|---|---|---|---|
| 1 | Storage engine | 🟢 Done and demoed | Benchmark reads/writes; kill process mid-write, show WAL recovery on restart |
| 2 | Consensus (Raft) | 🟢 Done and demoed | 3-node cluster, kill the leader, show automatic re-election |
| 3 | Orchestrator | 🔴 Not started | Deploy containers across nodes, kill a node, show rescheduling |
| 4 | Observability | 🔴 Not started | Live dashboard showing metrics during the Phase 3 failure scenario |
| 5 | AI ops agent | 🔴 Not started | Full kill-a-node scenario, narrated end-to-end by the agent's incident log |

🔴 not started · 🟡 in progress · 🟢 done and demoed

## Current focus

**Phase 3 — Orchestrator** is the next milestone. Use the frozen `ReplicatedStore`
contract in `docs/INTERFACES.md` for desired state. The L3 control API is still to be drafted
when work on that phase starts.

Phase 2 passed `go test ./... -count=1 -v` in `consensus/`. The three-process demo killed
leader node-a after a committed write. Node-b became leader, read that value, and committed
a second write. Node-a caught up after restart, an isolated node refused to acknowledge a write,
and both acknowledged values survived a full cluster restart. Peer RPCs use mutual TLS and
certificate identities. The demo also verifies that a client certificate cannot impersonate
a Raft voter.

Phase 1 verification:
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
- 2026-12-12 — Phase 2 will implement minimal Raft first: leader election, log replication,
  majority acknowledgment, and basic recovery. Snapshotting and membership changes are
  deferred. Arjun delegated the choice; this scope delivers the next demo sooner.
- 2026-12-12 — Completed the Phase 2 demo and froze the L2 contract. Raft assigns logical
  log indices independently of L1's local WAL sequence counter.

## Open decisions (from SRS §10, unresolved)

1. **Observability storage** — reuse L1's storage engine for metrics/logs vs. fall back to a
   dedicated time-series library if L1 doesn't perform well for that access pattern. Resolve
   during/after Phase 4 profiling.
