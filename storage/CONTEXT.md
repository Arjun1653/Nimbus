# storage/ — Layer 1: Storage Engine

**Status: 🟡 in progress — core implementation is present and tests pass locally.**

## What this module is

A custom key-value store: write-ahead log (WAL) for durability + a B-tree index for fast lookups.
No awareness of anything above it (consensus, orchestrator, etc. don't exist from this module's
point of view). Raw file I/O — not wrapping an existing embedded DB. This is the explicit
first-principles learning objective (see `docs/PROJECT_BRIEF.md`, "Why this project exists").

## Interface to implement

See `docs/INTERFACES.md` → "L1 → L2 boundary". It is mirrored as actual Go in `storage/kv.go` in
this folder.

## Requirements this module must satisfy (from SRS §3.1)

- FR-STORE-1: persist key-value pairs durably, surviving process restart.
- FR-STORE-2: write a WAL entry before applying any mutation.
- FR-STORE-3: maintain a B-tree (or equivalent) for point/range lookups without full scans.
- FR-STORE-4: expose get/put/delete/range-scan.
- FR-STORE-5: on restart, replay WAL to reach consistent state before accepting new ops.

## Record format (SRS §6.1)

`key []byte`, `value []byte`, `version/seq uint64` (monotonic, doubles as WAL order and future
Raft log index), `tombstone bool` (marks deletes — needed later so L2 replicates deletes
correctly, not just drops them locally).

## Phase 1 demo target

Benchmark point reads/writes and document numbers. Kill the process mid-write (`kill -9`), restart,
show WAL recovery brings it back to a consistent state with no corruption.

## Open questions specific to this module

- Does the B-tree get persisted to disk, or rebuilt from the WAL on every startup? Not decided
  yet — reasonable to start with "rebuild from WAL on startup" (simpler, and startup replay is
  required anyway per FR-STORE-5) and only add index persistence later if startup time becomes a
  real problem at larger data volumes.
- Fsync policy: fsync on every write (safest, slowest) vs. batched/periodic fsync (faster, small
  durability window). Start with fsync-per-write for correctness; revisit once benchmarked.

## Session log

*(Append a short note here at the end of each work session — what got done, what's half-finished,
anything the next session/agent needs to know.)*

- 2026-08-20 — Module scaffolded. Nothing implemented yet. `kv.go` has the interface stub only.
- 2026-08-20 — Implemented a first working store: an append-only, checksummed WAL with
  fsync-per-mutation; an in-memory custom B-tree (minimum degree 16) rebuilt by WAL replay;
  tombstone-aware `Get`, `Put`, `Delete`, and ordered `RangeScan`; and tests for persistence,
  recovery, incomplete-tail truncation, and B-tree splits. WAL record layout is big-endian:
  sequence (8 bytes), flags (1), key length (4), value length (4), CRC-32 (4), magic (4), then
  key/value payload. A partial final record is truncated on open; a complete record with invalid
  magic/checksum fails open.
- 2026-08-28 — Installed Go 1.26.7 and verified the storage module with `go test ./...`; all
  tests pass. Removed the invalid prototype-style `Open` declaration from `kv.go`, leaving the
  implementation in `store.go` as the single definition.
- 2026-08-28 — Added `BenchmarkStorePut` and `BenchmarkStoreGet`. On a 13th Gen Intel Core
  i5-13420H / Windows amd64, `Put` measured 82.2 µs/op and `Get` measured 131.9 ns/op with
  `go test -run '^$' -bench='BenchmarkStore(Put|Get)$' -benchmem -benchtime=2s`.
- 2026-08-28 — Added `cmd/crashdemo`, which writes continuously in `write` mode and reopens the
  WAL in `recover` mode. Verified abrupt process termination and recovery on Windows: `seq=24`,
  `records=24`, and a 1,591-byte WAL after termination.
