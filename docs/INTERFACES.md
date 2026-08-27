# Interface Contracts

These are the frozen boundaries between layers. Any agent implementing a layer should only need
the interface of the layer *below* it — not its internals — to do its job. This is what makes it
safe to hand different layers to different agents/sessions later.

**Rule: changing a signature here is a breaking change to every layer above it.** If a layer
above needs something not in its dependency's interface, that's a signal to come back here and
extend the contract deliberately — not to reach into internals.

Status legend: 🟢 implemented and stable · 🟡 drafted, not yet implemented · ⚪ not yet drafted

---

## L1 → L2 boundary: the `KV` store interface (🟢 implemented and stable)

Consumed by: the consensus layer (each Raft node runs one local KV instance) and, later, the
observability collector (L4), which persists into this same interface.

```go
// package storage

// KV is the interface every layer above the storage engine depends on.
// Implementations must be crash-safe: after a Put/Delete returns success,
// the change must survive a process crash (WAL is written before ack).
type KV interface {
    Get(key []byte) (value []byte, found bool, err error)
    Put(key []byte, value []byte) error
    Delete(key []byte) error // writes a tombstone, does not immediately reclaim space
    RangeScan(start, end []byte) (Iterator, error)

    // Seq returns the current WAL/version sequence number — used by Raft as
    // the log index it is replicating.
    Seq() uint64

    // Close flushes and closes the local store.
    Close() error
}

type Iterator interface {
    Next() bool
    Key() []byte
    Value() []byte
    Close() error
}
```

Record format (from the SRS, §6.1): `key []byte`, `value []byte`, `version/seq uint64`
(monotonically increasing — WAL ordering + Raft log index), `tombstone bool`.

---

## L2 → L3 boundary: the replicated-store API (⚪ not yet drafted)

Consumed by: the orchestrator control plane, to read/write desired-state workload specs and
elect-aware operations (only the leader accepts writes).

Will need, at minimum: a `Propose(op)` call that only succeeds once committed to a majority, a
way to read current committed state (likely just the `KV` interface again, since L2's whole job
is making L1 fault-tolerant — L3 may see nearly the same interface as L1 plus leader/term
metadata), and `Leader()`, `Term()`, `Members()` per FR-RAFT-5.

**Draft when Phase 2 begins** — don't guess the shape before Raft's actual implementation forces
the real questions (e.g. does Propose block until committed, or is it async with a callback?).

---

## L3 → L4 boundary: the control API (⚪ not yet drafted)

Consumed by: the AI ops agent (L5) — this is the *only* way L5 is allowed to act (FR-AGENT-5).
Also consumed by the dashboard for workload submission.

Will need at minimum: `SubmitWorkload(spec)`, `GetWorkloadStatus(id)`, `Restart(containerID)`,
`Reschedule(workloadID)`, `RollBack(workloadID)` — i.e. exactly the safe action set from
FR-AGENT-5, no broader.

**Draft when Phase 3 begins.**

---

## L4 → L5 boundary: the observability query API (⚪ not yet drafted)

Consumed by: the AI ops agent (diagnosis input) and the dashboard.

Will need at minimum: `QueryMetrics(nodeID, metricName, timeRange)`, `QueryLogs(containerID,
timeRange)`, per FR-OBS-3/4.

**Draft when Phase 4 begins.**

---

## Notes

- Only the L1→L2 interface is stable right now because Phase 1 is complete and Phase 2 is next.
  Drafting the others now would mean guessing shapes before the layer below is real — better to
  draft each one right before its consuming phase starts, once the actual constraints are known.
- All of these should end up as actual `.go` files (e.g. `storage/kv.go` containing just the
  interface) that implementations satisfy — not just prose in this doc. This doc explains *why*
  the shape is what it is; the code is the actual contract.
