# dashboard/ — React/TypeScript Dashboard

**Status: Cluster, telemetry and incident views implemented and demoed.**

## What this module will be

React + TypeScript + Vite + Tailwind. Visualizes cluster health, workloads, metrics, and the AI
agent's incident log. Consumes REST/JSON from the control-plane API and the observability query
API.

## Note on timing — this one's different from the others

Unlike the backend layers, the dashboard doesn't have to wait for every layer to be complete: it
can be scaffolded and built incrementally against whichever backend APIs exist so far (e.g.
cluster/node view once L2's leader/term/membership exposure exists in Phase 2, workload view once
L3 exists in Phase 3, etc.) per FR-DASH-1..4. It's a reasonable candidate to hand to a separate
agent/session once there's at least one real API to point it at — just make sure whoever's
building it is reading the actual current shape of the API from `docs/INTERFACES.md`, not
guessing ahead of it.

## Requirements (SRS §3.6, FR-DASH-1..4)

Cluster membership, current Raft leader, node health; running workloads (desired vs. actual
state) and recent scheduling events; per-node/per-workload metrics; the AI agent's incident log
with reasoning and actions taken.

## Run and verify

Install dependencies with `npm ci` and build with `npm run build`. Set the
collector's `dashboard_dir` to this module's `dist` directory. The collector serves
the UI and queries on one mutual-TLS origin. The dashboard polls leader, node
reachability and workload placements, and displays node, workload and container
metrics with container logs and recent events.

The Phase 4 process demo verified that an open Chrome page updates after leader
and agent failure, using a temporary reader certificate. See
`observability/CONTEXT.md` for the demo command.

Phase 5 adds the Incident log panel when the dashboard is served by the ops
agent. It shows the diagnosis, proposed or attempted action, observed outcome,
and the incident timeline. See `agent/CONTEXT.md` for the mock and live demos.

## Session log

- 2026-12-13 — The dashboard treats observations older than 30 seconds as stale
  and counts a replica only when its assignment and fresh node telemetry agree.
  Polling requests time out so the UI can retry. The Chrome demos exercised
  container logs, real node failure and recovery, a frozen overview, incident
  timeline expansion and a 390-pixel viewport. The dashboard expects the
  collector to poll more frequently than the freshness threshold.
