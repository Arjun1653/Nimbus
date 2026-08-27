# observability/ — Layer 4: Observability Pipeline

**Status: ⚪ not started. Do not begin until Phase 3 (`orchestrator/`) is demoed and stable.**

## What this module will be

Collects metrics (CPU/memory/container status) and logs from every node, in a
time-series-queryable form. Notably: persisted back into the *same* Layer 1 storage engine rather
than a separate database (open decision — see below). Go agents exposing Prometheus-style metrics
→ central collector.

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `orchestrator/` Phase 3 demo has passed.
3. Resolve open decision #2 in `docs/STATUS.md`: reuse `storage.KV` for metrics/logs vs. a
   dedicated time-series library — attempt reuse first, profile, fall back only if genuinely
   inadequate for the time-series access pattern.
4. Draft the L4→L5 query API in `docs/INTERFACES.md` (`QueryMetrics`, `QueryLogs`).

## Requirements (SRS §3.4, FR-OBS-1..4)

Collect metrics at regular interval from every node; collect/centralize logs from every running
container; store metrics queryably (e.g. "this node's memory over the last hour"); expose a query
API used by both the dashboard and the AI agent.

## Phase 4 demo target

Live dashboard showing metrics during the Phase 3 kill-a-node failure scenario.
