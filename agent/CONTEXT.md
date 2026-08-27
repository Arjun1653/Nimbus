# agent/ — Layer 5: AI Ops Agent

**Status: ⚪ not started. Do not begin until Phase 4 (`observability/`) is demoed and stable.**

## What this module will be

Python (not Go — LLM/agent tooling ecosystem). Watches Layer 4 for anomalies, reasons about root
cause using an LLM, either proposes or autonomously executes remediation (restart / reschedule /
roll back) **through the Layer 3 control API only — never touching infrastructure directly.**
Logs every diagnosis + action + outcome to a persistent incident log. Directly extends the
author's prior autonomous-coding-agent project patterns.

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `observability/` Phase 4 demo has passed.
3. The action set is deliberately restricted — FR-AGENT-5: restart, reschedule, roll back to
   last-known-good image, and *nothing else*. Do not add new action types without updating
   `docs/INTERFACES.md`'s L3→L4 control API and flagging it — this is a safety boundary, not
   just a scope boundary.

## Requirements (SRS §3.5, FR-AGENT-1..5)

Periodically evaluate metrics/logs for anomalies (crash-looping, sustained high resource use,
unreachable nodes); use an LLM to reason about likely root cause with relevant recent history;
propose-for-approval or (if autonomous mode configured) execute directly via the orchestrator's
control API; record every diagnosis + action + reasoning trail in a persistent incident log;
never act outside the predefined safe set.

## Phase 5 demo target

Full kill-a-node scenario, narrated end-to-end by the agent's incident log (plain-English note:
what happened, what it did, confirmation no further action needed).
