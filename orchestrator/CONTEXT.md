# orchestrator/ — Layer 3: Container Orchestrator

**Status: ⚪ not started. Do not begin until Phase 2 (`consensus/`) is demoed and stable.**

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
