# Interface Contracts

These are the frozen boundaries between layers. Any agent implementing a layer should only need
the interface of the layer *below* it — not its internals — to do its job. This is what makes it
safe to hand different layers to different agents/sessions later.

**Rule: changing a signature here is a breaking change to every layer above it.** If a layer
above needs something not in its dependency's interface, that's a signal to come back here and
extend the contract deliberately — not to reach into internals.

Status legend: 🟢 implemented and stable · 🟡 drafted, implementation in progress · ⚪ not yet drafted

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

## L3 → L4 boundary: the control API (🟢 implemented and stable)

Consumed by: the AI ops agent (L5) — this is the *only* way L5 is allowed to act (FR-AGENT-5).
Also consumed by the dashboard for workload submission.

```go
// package orchestrator
type ControlAPI interface {
    SubmitWorkload(context.Context, WorkloadSpec) error
    GetWorkloadStatus(context.Context, string) (WorkloadStatus, error)
    Restart(ctx context.Context, containerID string) error
    Reschedule(ctx context.Context, workloadID string) error
    RollBack(ctx context.Context, workloadID string) error
}
```

- `SubmitWorkload` creates or updates desired state and returns after Raft
  commits it. Container changes happen during reconciliation.
- `GetWorkloadStatus` returns the committed spec and last reconciled assignments.
  An unassigned replica has no node ID.
- The three remediation methods are the safe action set (FR-AGENT-5). They
  commit a desired change before returning. Restart replaces the assigned
  container for a slot. Reschedule moves assigned slots to other healthy nodes
  as they become available. Rollback restores the last observed running image
  different from the desired one. The controller records an image after all
  desired replicas are observed running under its configuration.

The standalone control plane provides this contract over mutual TLS and JSON:

| Method and path | Role | Success |
|---|---|---|
| `PUT /v1/workloads/{id}` | Operator | 202 after committing the supplied `WorkloadSpec` |
| `GET /v1/workloads/{id}` | Operator or remediator | 200 with `WorkloadStatus` |
| `POST /v1/containers/{id}/restart` | Operator or remediator | 202 after committing replacement |
| `POST /v1/workloads/{id}/reschedule` | Operator or remediator | 202 after committing a move request |
| `POST /v1/workloads/{id}/rollback` | Operator or remediator | 202 after committing the target image |

Certificates are authorized by configured DNS SANs. Followers return 503 and
include `X-Nimbus-Leader` when they know the leader ID. A missing workload or
container returns 404, and an action with no eligible target returns 409.
Timeouts can leave the result unknown.

Phase 4 adds a separate read-only telemetry surface alongside the frozen
control routes. A certificate allowlisted in `telemetry_readers` can call
`GET /v1/cluster` on the active control plane for the leader, term, membership
and workload assignments. Agents allow telemetry-reader certificates on
`GET /v1/telemetry` for host resource measurements and managed container stats,
and `GET /v1/telemetry/containers/{id}/logs?since=…&until=…&limit=…` for bounded
Docker log windows. The allowlist does not grant placement or remediation access.

---

## L4 → L5 boundary: the observability query API (🟢 implemented and stable)

Consumed by: the AI ops agent (diagnosis input) and the dashboard.

```go
// package observability
type QueryAPI interface {
    QueryMetrics(context.Context, MetricQuery) (Results[MetricPoint], error)
    QueryLogs(context.Context, LogQuery) (Results[LogEntry], error)
}
```

| Read-only HTTPS route | Query |
|---|---|
| `GET /v1/overview` | Latest node samples and reachability, leader, workloads and recent events |
| `GET /v1/metrics` | `metric` and either `node` with optional `container`, or `workload` |
| `GET /v1/logs` | `container` |

Metrics and logs require `start` and `end` as RFC 3339 timestamps over a
half-open range of up to 24 hours. Results are newest within the optional
`limit`, ordered chronologically, with a `truncated` flag. The default is 500,
with maximums of 5,000 metric points and 500 log lines. A reader certificate
must be authorized by its configured DNS SAN. The dashboard is served from
the same origin when its build directory is configured.

`cpu_percent` means host share for a node and percentage of one CPU core for
a container or workload. Workload totals sum resource observations from
currently assigned running containers that reported a sample. Logs include the
source stream and identify truncated lines. Node and container metric history
outlives a collector restart. Overview and recent events reflect its current run.
After the first poll, the overview includes an optional RFC 3339 `observed_at`
timestamp for that collection cycle, even if all node probes failed. Fetching
the same snapshot again does not change this timestamp.

---

## L5 → dashboard boundary: incident journal

The ops agent serves `GET /v1/incidents` as `{"items": [...]}` over mutual
TLS. It returns up to 50 recent incidents, newest first. Each item includes
`incident_id`, `timestamp`, `signal.symptom`, `phase`, `diagnosis`, `proposal`,
`action_taken`, `outcome` and an `events` timeline. The agent can serve the
static dashboard and proxy the three existing L4 read routes on that origin.
This viewer surface is read-only. Approvals run through the local agent CLI
and any mutations use the existing L3 action routes.

---

## Notes

- The storage, replicated store, control and observability query interfaces are implemented.
- All of these should end up as actual `.go` files (e.g. `storage/kv.go` containing just the
  interface) that implementations satisfy — not just prose in this doc. This doc explains *why*
  the shape is what it is; the code is the actual contract.
