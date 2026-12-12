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

    // Seq returns the current local WAL/version sequence number.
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

Record format: `key []byte`, `value []byte`, `version/seq uint64` (local WAL
ordering), `tombstone bool`. Phase 2 keeps separate logical Raft indices because
the local WAL also records term, vote, and state-machine writes. The L1 signatures
are unchanged.

---

## L2 → L3 boundary: the replicated-store API (🟢 implemented and stable)

Consumed by the orchestrator control plane to store and reload desired state.

```go
// package consensus
type ReplicatedStore interface {
    Propose(context.Context, Command) (uint64, error)
    Get(context.Context, []byte) ([]byte, bool, error)
    RangeScan(context.Context, []byte, []byte) ([]Record, error)
    ClusterStatus() ClusterStatus
}
```

- `Command` contains `Key, Value []byte` and `Delete bool`. Successful proposals
  return the committed Raft log index after majority replication and durable local
  application. A timeout or leadership change after submission leaves the result
  unknown. The encoded command limit is 256 KiB.
- `Get` and `RangeScan` are leader-only, linearizable reads. `RangeScan` returns
  copied `Record{Key, Value}` pairs in byte order over `[start, end)`. An empty
  bound is unbounded. A replica that is a follower or candidate returns
  `ErrNotLeader`.
- `ClusterStatus` reports the local node ID, role and term, the last known
  leader ID, the commit and applied indices, and fixed membership. An empty leader
  ID means the replica has no current hint.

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

- The L1→L2 and L2→L3 interfaces are implemented. Draft the later interfaces as
  their phases begin, once the actual constraints are known.
- All of these should end up as actual `.go` files (e.g. `storage/kv.go` containing just the
  interface) that implementations satisfy — not just prose in this doc. This doc explains *why*
  the shape is what it is; the code is the actual contract.
