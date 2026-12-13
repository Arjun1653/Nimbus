# Status

Last updated 2026-12-13. The cross-layer debugging pass and mock demo are complete.
Live Claude verification remains pending.

## Milestone tracker

| Phase | Layer | Status | Demo criteria |
|---|---|---|---|
| 1 | Storage engine | 🟢 Done and demoed | Benchmark reads/writes; kill process mid-write, show WAL recovery on restart |
| 2 | Consensus (Raft) | 🟢 Done and demoed | 3-node cluster, kill the leader, show automatic re-election |
| 3 | Orchestrator | 🟢 Done and demoed | Deploy containers across nodes, kill a node, show rescheduling |
| 4 | Observability | 🟢 Done and demoed | Live dashboard showing metrics during the Phase 3 failure scenario |
| 5 | AI ops agent | 🟡 In progress | Full kill-a-node scenario, narrated end-to-end by the agent's incident log |

🔴 not started · 🟡 in progress · 🟢 done and demoed

## Current focus

**Phase 5 — AI Ops Agent** has a local anomaly detector, mock and Claude
providers, safe remediation through L3, and a persistent incident log exposed
in the dashboard. Claude is gated behind explicit live mode and a persistent
call budget. See `agent/CONTEXT.md` for setup and live verification.

## Project review on 2026-12-13

- Fixed WAL recovery after a complete header with no payload and excluded a
  second writer. Verified three forced exits and reopens on the same WAL.
- Verified that Raft point and range reads require a fresh quorum without
  appending entries. Repeated process failovers preserved acknowledged writes.
  Isolated leaders rejected reads and writes.
- Fixed obsolete placements and pending actions after scaling down or stopping.
  Reran Docker rescheduling, agent cleanup, API role and remediation checks.
- With Arjun's approval, the overview gained an optional `observed_at` field.
  The dashboard and incident monitor use it to detect stale observations.
  Service recovery also requires fresh evidence of the assigned containers.
  The Go method signatures are unchanged.
- The latest mock run killed node-a's controller and agent. Node-b became
  leader, all three replicas were confirmed running and the incident survived
  a monitor restart. Chrome also checked the timeline and mobile viewport.
  All 14 agent tests passed. A per-journal limit keeps each live demo to one
  attempted diagnosis even across a UTC day boundary.
- The Linux race detector passed for the Go modules. The live failure demos
  ran on one Docker Desktop host. Separate-host network partitions, extended
  ingestion, and the paid Claude endpoint remain unverified. The Raft log and
  telemetry WAL still have no compaction. Infrastructure and CI/CD directories
  contain planning notes only.

## Prior verification

The first Phase 5 mock Docker/Chrome demo killed node-c's controller and agent.
Node-a became leader, all three replicas recovered on reachable nodes, and
Chrome displayed the durable incident saying no agent action was needed.
Restarting the monitor preserved the incident. No Claude credits were used.

The Phase 4 Docker Desktop demo verified real telemetry and left Chrome on the
dashboard while it killed node-a's control-plane and agent processes. The same
page reported the outage, a new leader and all three replicas running across
the two surviving nodes. The collector saw the restarted agent recover. The demo
uses one physical host and cleans up its containers and processes.

The initial Windows benchmarks measured roughly 105–116 µs per durable metric
write and 3–15 ms for the one-hour query (1,200 points for one of three nodes).
Layer 1 storage is the working implementation for the demo. A sustained
log-heavy profile is needed before resolving the long-term storage decision.

The Phase 3 Docker Desktop demo used three control planes and three agents on
loopback. Killing the leader's controller and agent elected a new leader and
restored all three replicas on two surviving logical nodes. Restarting the
failed agent removed its stale container. The demo also verified certificate
role restrictions and all three remediation actions. See `orchestrator/CONTEXT.md`
for the command and the limits of the local simulation.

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
- 2026-12-12 — Completed the Phase 3 process-failure demo and froze the L3 control API.
  Each control plane hosts a Raft member. The replicated-store signatures are unchanged.
- 2026-12-13 — Completed the Phase 4 browser failover demo and documented the L4
  query API. L3 telemetry routes are additive and have separate reader allowlists.

## Open decisions (from SRS §10, unresolved)

1. **Observability storage** — the local demo uses L1. Compare sustained ingestion,
   WAL growth and retention needs before choosing a permanent L1 design or a
   dedicated time-series library.
