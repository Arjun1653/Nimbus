# consensus/ — Layer 2: Raft Consensus

**Status: Phase 2 implemented. The local three-process failover demo passes.**

## What this module will be

Self-implemented Raft (leader election, log replication, majority-write ack), replicating the
`storage.KV` from Layer 1 across 3+ nodes. Depends only on the `KV` interface from
`docs/INTERFACES.md` — must not depend on `storage/`'s internals. gRPC + Protobuf for inter-node
RPC (heartbeats, vote requests, log replication).

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `storage/` Phase 1 demo (WAL crash-recovery) has passed — see `docs/STATUS.md`.
3. Draft the L2→L3 interface in `docs/INTERFACES.md` (currently a placeholder) based on the real
   shape Raft ends up needing — then implement against it.
4. Scope decided 2026-12-12: minimal Raft first; snapshots and membership changes are deferred.

## Requirements (SRS §3.2, FR-RAFT-1..5)

Replicate across 3+ nodes; elect/re-elect leader automatically; ack writes only after majority
replication; survive minority-node failure without data loss or split-brain; expose
leader/term/membership for the orchestrator and dashboard.

## Phase 2 demo target

3-node cluster, kill the current leader, show automatic re-election and continued availability.

Run from this module:

```powershell
go test -run '^TestProcessFailover$' -count=1 -v ./cmd/raftnode
```

The demo launches three copies of the node server with temporary certificates and data
directories. It verifies leader replacement, preservation of acknowledged writes, catch-up of
the restarted node, rejection of writes after losing quorum, and a full cluster restart.

To run a node separately, build with `go build ./cmd/raftnode`. Configure a shared private CA,
and use a separate directory and certificate for each node. Certificates need the node ID as a
DNS SAN and must allow client and server authentication. Use the same membership list on all
nodes. Example for one member:

```powershell
.\raftnode.exe -id node-a -cluster 'node-a=127.0.0.1:7001,node-b=127.0.0.1:7002,node-c=127.0.0.1:7003' -data data-a -ca ca.pem -cert node-a.pem -key node-a.key
```

L3 should use `consensus.ReplicatedStore`. The protobuf `Store` service supports the demo's
status, proposal, and point reads. Any client authorized by the private CA can use this
service. Raft peer requests additionally match the claimed node ID to the certificate.
To regenerate the stubs from this directory, use protoc with `protoc-gen-go` v1.36.5
and `protoc-gen-go-grpc` v1.5.1:

```powershell
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative internal/raftpb/raft.proto
```

## Session log

- 2026-12-12 — Reviewed the Phase 2 starting point and requested the required Raft scope
  decision. No implementation started. The L1 contract describes `Seq()` as a future Raft log
  index, but it increments for every local KV mutation; Raft metadata and log persistence may
  require additional mutations. Design must account for that distinction without relying on L1
  internals or silently changing the frozen contract.
- 2026-12-12 — Arjun delegated the scope choice; chose minimal Raft. Added a standalone Go
  module and initial durable state, vote, and follower append rules using only `storage.KV`.
  State is persisted as one KV value, and Raft log indices are tracked separately from L1's
  mutation sequence. This is a foundation only: elections, leader replication, state-machine
  application, networking, and the three-node demo remain. Commit index is currently volatile;
  restart recovery and state-machine application need to account for that before integration.
  `go test ./...` passes in both consensus and storage.
- 2026-12-12 — Added transport-independent fixed-membership election and leader replication
  logic, majority commit tracking, and a three-node in-process failover test. The caller must
  drive elections and RPCs, and allow at most one append request per follower in flight. Fixed
  follower commit advancement to exclude an unmatched local suffix. This is not yet a running
  cluster: timers, transport, committed-entry application, recovery integration, and the
  process-failure demo remain; no L2 interface is frozen yet.
- 2026-12-12 — Added a durable key-value state machine, command encoding, and access to committed
  log entries. Applied index and data are written atomically in one dedicated KV value; binary
  keys are supported. On restart the caller must wait until the leader reestablishes commit and
  apply only committed entries in order. Application is not yet wired to a runtime; validate
  commands before proposing them. The full state is rewritten per application (a simple early
  implementation, not Raft log compaction). Timers, networking, integration and crash testing,
  and the process-failure demo remain.
- 2026-12-12 — Wired automatic elections, heartbeats, majority commit, durable application,
  and recovery to a runnable node server. Membership is fixed and checked on reopen. A
  new leader commits a no-op so it can recover earlier commits without a client write.
  The runtime serves gRPC/Protobuf over mutual TLS and exposes the L2 contract documented
  in `docs/INTERFACES.md`. Reads commit a barrier. Both the log and the machine currently
  rewrite their entire value, so write amplification and log growth remain known limits.
- 2026-12-12 — Extracted `StartMember` from the standalone startup path so the
  orchestrator can host a TLS Raft member and use its existing `ReplicatedStore`
  interface. The peer-only startup option prevents raw store RPC access on
  control-plane members. The Phase 2 standalone server retains its demo API.
- 2026-12-13 — Replaced per-read log entries with fresh majority acknowledgments.
  Reads wait for this term's opening no-op and all earlier proposals to apply.
  Each peer reply covers only reads waiting when the request was prepared.
  Delayed replies, overlapping reads, isolation and a leadership change are
  covered. Repeated reads leave both local WAL sequences unchanged. Fatal
  application or persistence failures now reach the host through `Member.Done`.
  Writes still rewrite the Raft log and state-machine values.
