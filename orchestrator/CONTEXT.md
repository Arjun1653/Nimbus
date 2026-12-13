# orchestrator/ — Layer 3: Container Orchestrator

**Status: Phase 3 implemented and demoed on Docker Desktop.**

## What this module will be

A mini Kubernetes: reads desired workload state from the Raft-backed store (Layer 2), schedules
real Docker containers across nodes via per-node agents, reschedules automatically on node
failure. Two binaries: the control-plane scheduler and the per-node agent (Docker Engine API via
the official Go SDK). Depends only on the L2→L3 interface from `docs/INTERFACES.md`.

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `consensus/` Phase 2 demo has passed.
3. Draft the L3→L4 control API in `docs/INTERFACES.md` — this is the *only* interface the AI
   agent (L5) is ever allowed to act through (FR-AGENT-5), so get its action set right: submit
   workload, get status, restart, reschedule, roll back — nothing broader.

## Requirements (SRS §3.3, FR-ORCH-1..5)

Accept workload specs (image, replica count, resource hints); store desired state in the
Raft-replicated store, not local memory; per-node agent starts/stops real containers and reports
status; detect unhealthy nodes and reschedule their containers; continuous reconcile loop
(desired vs. actual), not one-shot.

## Phase 3 demo target

Deploy containers across the cluster, kill a node, show its containers rescheduled onto healthy
nodes.

## Run the Phase 3 demo

From `orchestrator/`, run `go test ./...` for the controller test against a local Raft
replica, using simulated node agents. This module uses Go 1.24 or later for the Docker SDK.

With Docker Desktop running and a local image tag whose default command stays up
(for example, `nginx:alpine`), run the opt-in process demo. It builds both binaries,
generates short-lived certificates, and starts three control-plane and three
node-agent processes. It submits a workload over HTTPS, kills the leader's
controller and agent, waits for three running replicas on the surviving nodes,
and verifies that the returning agent removes its obsolete container. It also
checks certificate roles and restart, reschedule, and rollback through HTTPS.
The demo removes its processes and containers afterward.

```powershell
$env:DOCKER_HOST = docker context inspect --format '{{.Endpoints.docker.Host}}'
$env:NIMBUS_DOCKER_TEST_IMAGE = 'nginx:alpine'
go test -run '^TestNodeFailureDemo$' -count=1 -v ./cmd/controlplane
```

All six processes in the demo run on one host. They share one Docker Engine,
with ownership labels separating logical nodes. An isolated agent's containers
can continue running until the agent reconnects and receives fresh placements.
Rollback eligibility uses Docker's running state for every desired replica.

## Run the binaries

Build the independent agent with `go build ./cmd/nodeagent`. It uses a stable cluster and
node ID to identify owned containers. Its HTTPS server certificate must match the address
used by the controller. Controller client certificates must include an allowed DNS SAN
and be signed by the configured private CA. One agent process should own each identity
and state directory.

```powershell
.\nodeagent.exe -id node-a -cluster nimbus-dev -listen 127.0.0.1:7443 -data data-a -ca ca.pem -cert node-a.pem -key node-a.key -controllers control-a
```

Build the control plane with `go build ./cmd/controlplane` and run
`controlplane -config controlplane.json`. Example configuration for the first
member of a local cluster:

```json
{
  "id": "control-a",
  "listen": "127.0.0.1:8441",
  "data_dir": "control-data-a",
  "ca": "ca.pem",
  "cert": "control-a.pem",
  "key": "control-a.key",
  "raft_members": {
    "control-a": "127.0.0.1:7001",
    "control-b": "127.0.0.1:7002",
    "control-c": "127.0.0.1:7003"
  },
  "agents": {
    "node-a": "https://127.0.0.1:7443",
    "node-b": "https://127.0.0.1:7444",
    "node-c": "https://127.0.0.1:7445"
  },
  "operators": ["operator"],
  "remediators": ["remediator"]
}
```

Use the same membership and agent map on all controllers. Give each process its
own listen address, data directory and certificate. Each control-plane certificate
must be valid for TLS client and server authentication and contain its Raft ID as
a DNS SAN plus the DNS name or IP address used by API clients. Configure all three
controllers in each agent's `-controllers` list. `reconcile_interval` and
`heartbeat_timeout` default to `1s` and `5s`. Paths are relative to the process's
working directory.

The HTTPS routes and role rules are in `docs/INTERFACES.md`. For example, on a
client with an operator certificate and a PEM-capable curl:

```sh
curl --cacert ca.pem --cert operator.pem --key operator.key \
  -X PUT -H 'Content-Type: application/json' \
  -d '{"image":"nginx:alpine","replica_count":3}' \
  https://127.0.0.1:8441/v1/workloads/web
```

## Session log

- 2026-12-12 — Added workload submission, status, and a leader-driven reconciliation
  loop. Desired state and assignments reside under `orchestrator/workloads/`. Probes
  and application calls run concurrently across nodes. The controller keeps heartbeat
  grace periods in memory, so a process restart clears them.
- 2026-12-12 — Added the Docker SDK agent, persistent term checks, and the standalone
  HTTPS service. The local integration demo exercises the controller and real containers.
  Partitioned containers can continue running until their agent reconnects and receives
  the current placement. The demo using independent process failure is still pending.
- 2026-12-12 — Added the control-plane binary, workload and remediation HTTPS API, and
  role separation. The Windows/Docker Desktop process-failure demo passed. The active
  controller and agent were killed, the new leader restored the desired replica count,
  and restarting the agent cleaned up its old container. The app ships with the existing
  Raft store interface and a shared member startup helper.
- 2026-12-13 — Phase 4 added read-only cluster and agent telemetry endpoints.
  Configure `telemetry_readers` on the control plane and `-telemetry-readers`
  on node agents for the collector's certificate SAN. The Phase 3 control
  contract was extended with separate routes. Its existing methods and roles
  retain their behavior.
- 2026-12-13 — Scale-down and stop discard obsolete per-slot moves, restarts
  and assignments. Heartbeat grace periods reset on a new leader term. The
  controller checks for a term change between reading and submitting a change.
  Invalid Docker references are rejected on submission, and older records
  remain readable for correction. The standalone Docker failover, cleanup,
  role checks and all three remediation actions passed again.
