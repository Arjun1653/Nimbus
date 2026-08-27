# dashboard/ — React/TypeScript Dashboard

**Status: ⚪ not started.**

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
