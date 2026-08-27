# Nimbus — Project Brief (AI Context File)

Use this file to get full context on the "Nimbus" project quickly. It's a self-hosted mini
cloud platform, built as five layers, each implemented from first principles rather than
assembled from existing infra tools. Full formal spec is in `Nimbus_SRS.docx` — this file is
the condensed version for quick AI/assistant context-loading.

## One-line pitch

Build the actual architecture underneath a real cloud platform — a custom database, made
fault-tolerant with a self-implemented Raft consensus protocol, running a container
orchestrator on top of that replicated state, watched by an observability pipeline, operated
autonomously by an AI ops agent — as one coherent system, not five disconnected tools.

## Why this project exists

Author (Arjun Padewar, BTech IT student) wants to close specific skill gaps — **DBMS depth,
AWS hosting, system programming, Dockerization** — with **software dev + DevOps as top
priority** — while producing something differentiated (explicitly rejected a more generic
"mini Heroku/PaaS clone" idea for being overdone and not differentiating enough). Reuses
existing strengths: Django/DRF-style API design instincts, React/TypeScript, Celery/Redis
async patterns, and prior experience building an LLM-based autonomous coding agent (directly
extended into Layer 5 here).

## The five layers (bottom to top, each = one architectural aspect)

1. **Storage engine** — a custom key-value store: write-ahead log (WAL) for durability + a
   B-tree index for fast lookups. The foundation everything else sits on.
2. **Consensus layer** — self-implemented **Raft**: replicates the Layer 1 store across 3+
   nodes, with leader election and majority-write acknowledgment, so the cluster survives node
   failures without data loss or split-brain. Plays the role etcd plays for real Kubernetes.
3. **Container orchestrator** — a mini Kubernetes: reads desired workload state from the
   Raft-backed store, schedules real Docker containers across nodes via per-node agents, and
   reschedules automatically when a node fails. Gets real fault tolerance "for free" because its
   source of truth (Layer 2) is already fault-tolerant.
4. **Observability pipeline** — collects metrics (CPU/memory/container status) and logs from
   every node, stores them in a time-series-queryable form — notably, persisted back into the
   *same* Layer 1 storage engine rather than a separate database, to keep one platform / one
   storage technology.
5. **AI ops agent** — watches Layer 4 for anomalies, reasons about root cause using an LLM
   (same instinct as the author's existing autonomous coding agent project), and either
   proposes or autonomously executes a remediation action (restart / reschedule / roll back)
   through Layer 3's control API only — never touching infrastructure directly. Logs every
   diagnosis + action + outcome to an incident log.

Plus a **React/TypeScript dashboard** on top, visualizing cluster health, workloads, metrics,
and the agent's incident log.

## The flagship demo (the "so what" moment)

3-node cluster running real workloads. Kill one node's process. In real time: Raft detects the
leader is gone and elects a new one; the orchestrator notices that node's containers are no
longer running and reschedules them onto healthy nodes; the dashboard shows a metrics blip and
recovery; the AI agent posts a plain-English incident note explaining what happened, what it
did, and that no further action is needed. One system, self-healing, end to end.

## Recommended tech stack

| Concern | Choice | Why |
|---|---|---|
| Storage engine (L1) | Go, custom WAL + B-tree, raw file I/O | First-principles goal; Go suits low-level byte/file handling |
| Consensus (L2) | Go, self-implemented Raft, gRPC + Protobuf for inter-node RPC | gRPC/Protobuf is the real-world standard for this |
| Orchestrator control plane (L3) | Go, custom scheduler / control loop | Same language as L1/L2 |
| Node agent (L3) | Go, Docker Engine API via official Go SDK | Manages real Docker containers per node |
| Observability collector (L4) | Go agents (Prometheus-style metrics exposition) → central collector persists into L1 storage engine | Reuses the custom storage engine instead of bolting on an unrelated DB |
| AI ops agent (L5) | Python, Anthropic API (or equivalent LLM), calls orchestrator's control API | Python fits the LLM/agent ecosystem; reuses prior agentic-coding-project patterns |
| Dashboard | React + TypeScript + Vite + Tailwind | Reused from prior projects |
| Inter-node comms | gRPC + Protobuf, TLS | Raft heartbeats/log replication, control-plane ↔ node-agent |
| External API | REST/JSON over HTTPS | Dashboard + external tooling |
| Container runtime | Docker (used as-is, not reimplemented) | Orchestrator schedules real containers; containerization itself is out of scope (separate optional exercise) |
| Cloud | AWS: EC2 (cluster nodes), VPC, IAM, S3 (artifacts/logs), ECR (images) | Matches AWS-hosting learning goal |
| IaC | Terraform | Reproducible provisioning |
| CI/CD | GitHub Actions | Tests, builds, image pushes to ECR, rollout |

**Language rationale:** Go for all core systems components (L1–L4) — the same language
Docker, Kubernetes, etcd, containerd, and Terraform are actually written in. Python only for
the AI agent (L5), where the LLM/tooling ecosystem is stronger.

## Data schemas (per layer)

```
# Layer 1 — storage engine record
key: bytes
value: bytes
version/seq: monotonically increasing int   (WAL ordering + Raft log index)
tombstone: bool                              (marks deletes for correct replication)

# Layer 3 — cluster metadata (stored via L1/L2)
Node:                 node_id, address, status[healthy|unreachable], last_heartbeat
WorkloadSpec:         workload_id, image, replica_count, resource_hints, desired_state
ContainerAssignment:  container_id, workload_id, node_id, status[pending|running|failed]

# Layer 4 — observability
MetricPoint: metric_name, node_id, container_id (nullable), timestamp, value
LogEntry:    container_id, node_id, timestamp, log_line

# Layer 5 — incident log
Incident: incident_id, timestamp, symptom, diagnosis_text, action_taken, outcome, related_node_id
```

## Repository layout

```
storage/         # L1 — Go module: WAL, B-tree index, KV API
consensus/        # L2 — Go module: Raft on top of storage/
orchestrator/     # L3 — Go module: control-plane scheduler + node-agent binary
observability/    # L4 — Go module: metrics/log collectors + query API
agent/            # L5 — Python module: LLM diagnosis + remediation logic
dashboard/        # React + TypeScript frontend
infra/            # Terraform: VPC, EC2 cluster, IAM, S3, ECR
.github/workflows/ # CI/CD pipeline definitions
```

## Build order (phased, each phase independently demonstrable)

1. **Storage engine** — demo: benchmark reads/writes; kill process mid-write, show WAL recovery.
2. **+ Consensus** — demo: 3-node cluster, kill the leader, show automatic re-election.
3. **+ Orchestrator** — demo: deploy containers across nodes, kill a node, show rescheduling.
4. **+ Observability** — demo: live dashboard showing metrics during the Phase 3 failure scenario.
5. **+ AI agent** — demo: full kill-a-node scenario, narrated end-to-end by the agent's incident log.

If time runs short, stopping after any phase still yields a complete, working, presentable
project (e.g. stopping after Phase 3 = "a self-built distributed key-value store with a working
container scheduler on top" — strong on its own).

## Open decisions (not yet resolved — flag if asked to help decide)

1. **Raft implementation depth** — minimal (leader election + log replication + basic recovery)
   vs. full (add log compaction/snapshotting, membership changes). Leaning minimal first,
   snapshotting as a later stretch.
2. **Observability storage** — reuse the Layer 1 storage engine for metrics/logs (reinforces
   "one platform, one storage technology") vs. fall back to a lightweight dedicated time-series
   library if L1 doesn't perform well for that access pattern once benchmarked in Phase 4.

## Explicitly out of scope (v1)

- Reimplementing containerization itself (namespaces/cgroups) — separate optional exercise,
  not part of Nimbus's core scope
- Multi-region deployment or cross-region replication
- Multi-tenant billing or team/org accounts
- Formal compliance (SOC2, GDPR processes, etc.)
- Non-containerizable or complex multi-process workloads

## Status

Phase 1 (storage engine) is complete and demoed: the WAL-backed B-tree store, tests, benchmarks,
and crash-recovery demo have all been verified. Next concrete step: begin Phase 2 (Raft
consensus) after resolving the implementation-depth decision in `docs/STATUS.md`.
