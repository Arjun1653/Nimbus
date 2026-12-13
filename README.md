# Nimbus

Nimbus is a self-hosted mini cloud platform built from the ground up. The project brings
together the parts that normally sit behind a cloud service: durable storage, replicated state,
container scheduling, monitoring, and automated operations.

The implementation starts with a custom key-value store, replicates it with
Raft and schedules containers from the replicated state. The React dashboard
shows live telemetry and the operations agent's incident history.

The goal is to understand and demonstrate how these pieces fit together, rather than hide the
interesting parts behind existing infrastructure products.

## How It Works

Each layer has one responsibility and uses published interfaces from lower layers.

1. **Storage engine** stores data in a B-tree index backed by a checksummed write-ahead log.
	Mutations are written and synced before they are acknowledged, and the index is rebuilt from
	the log after a restart.
2. **Consensus** replicates storage across multiple nodes using Raft. It handles leader
	election, log replication, and majority-acknowledged writes.
3. **Orchestrator** uses the replicated state to schedule workloads and keep the requested
	number of containers running across cluster nodes.
4. **Observability** collects node, container, and application data and persists it through the
	platform's storage interface.
5. **AI operations agent** inspects metrics and logs, explains incidents, and can request safe
	actions such as restarting or rescheduling a workload through the orchestrator API.

The local demo runs three logical nodes on one Docker host. When a node goes
down, Raft elects a new leader, workloads move to surviving nodes, the dashboard
shows the interruption and the operations agent records the recovery.

## Docs

- `docs/PROJECT_BRIEF.md` — project goals, architecture, data schemas, and technology choices
- `docs/Nimbus_SRS.docx` — full formal specification
- `docs/INTERFACES.md` — contracts between the layers
- `docs/STATUS.md` — milestone tracker, current focus, and open decisions

Each module also has a `CONTEXT.md` with its local design notes and current state.

## Layout

```
storage/          # L1 — Go: durable WAL-backed B-tree key-value store
consensus/        # L2 — Go: Raft consensus built on the storage interface
orchestrator/     # L3 — Go: control plane, scheduler, and node agent
observability/    # L4 — Go: metrics and log collection/query API
agent/            # L5 — Python: incident analysis and remediation requests
dashboard/        # React + TypeScript: cluster and workload dashboard
infra/            # Planning notes for AWS networking and deployment
.github/workflows/ # Planning notes for CI/CD
```

The Go layers are separate modules so they can be built and tested independently. The storage
interface is kept small and stable because it is the foundation for the layers above it.

## Development

Nimbus is being built in order from the storage layer upward. A layer is considered ready when it
works on its own and has a small demonstration of the behavior it is meant to provide.

For the current storage module:

```powershell
cd storage
go test ./...
```

The storage tests cover persistence across restart, WAL recovery, incomplete log tails, ordered
range scans, tombstones, and B-tree splits.

To run the crash-recovery demo on Windows, build the demo and start its writer:

```powershell
cd storage
go build -o crashdemo.exe ./cmd/crashdemo
New-Item -ItemType Directory -Force .demo-data | Out-Null
$writer = Start-Process .\crashdemo.exe -ArgumentList '-mode','write','-dir','.demo-data' -WindowStyle Hidden -PassThru
```

After the writer has created `.demo-data/wal.log`, terminate it abruptly and reopen the store:

```powershell
Stop-Process -Id $writer.Id -Force
$writer.WaitForExit()
go run ./cmd/crashdemo -mode recover -dir .demo-data
Remove-Item -Recurse -Force .demo-data
```

The recovery command should report a recovered sequence and record count. The WAL is synced on
each mutation, so records written before termination should be replayed after restart.

## Status

Phase 1, the storage engine, is complete. The WAL, B-tree index, KV operations, tests, benchmarks,
and crash-recovery demo are implemented and verified.

Phase 2 adds a fixed-membership Raft cluster with automatic leader election, majority write
acknowledgment, and restart recovery. Run the three-process demo from `consensus/`:

```powershell
go test -run '^TestProcessFailover$' -count=1 -v ./cmd/raftnode
```

Phase 3 adds an HTTPS control plane and Docker node agents. The node-failure
demo launches three control planes and agents, kills the leader and its agent,
and verifies rescheduling and remediation with real containers. See
[`orchestrator/CONTEXT.md`](orchestrator/CONTEXT.md) for the demo and setup.

Phase 4 adds metrics and log collection, an HTTPS query API, and the React
dashboard. The live demo verifies the dashboard updates during a real local
node-process failure. See [`observability/CONTEXT.md`](observability/CONTEXT.md).

Phase 5 adds the incident monitor, a mock provider and a budgeted Claude
adapter. The mock failover demo renders a durable incident in the dashboard.
See [`agent/CONTEXT.md`](agent/CONTEXT.md) for both demo modes.

See `docs/STATUS.md` for the remaining milestones and open decisions.
