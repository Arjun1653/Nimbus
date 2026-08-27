# Nimbus

A self-hosted mini cloud platform, built as five layers from first principles: custom storage
engine → self-implemented Raft consensus → container orchestrator → observability pipeline → AI
ops agent, plus a React/TypeScript dashboard.

**If you're an AI agent picking this up, read `AGENTS.md` first.**

## Docs

- `docs/PROJECT_BRIEF.md` — condensed project context, fast to load
- `docs/Nimbus_SRS.docx` — full formal spec
- `docs/INTERFACES.md` — frozen contracts between layers
- `docs/STATUS.md` — milestone tracker, current focus, decisions log

## Layout

```
storage/         # L1 — Go: WAL, B-tree index, KV API
consensus/        # L2 — Go: Raft on top of storage/
orchestrator/     # L3 — Go: control-plane scheduler + node-agent binary
observability/    # L4 — Go: metrics/log collectors + query API
agent/            # L5 — Python: LLM diagnosis + remediation logic
dashboard/        # React + TypeScript frontend
infra/            # Terraform: VPC, EC2 cluster, IAM, S3, ECR
.github/workflows/ # CI/CD pipeline definitions
```

Each module has its own `CONTEXT.md` — read the one for whichever module you're working in.

## Status

Phase 1 (storage engine) is the current focus. See `docs/STATUS.md`.
