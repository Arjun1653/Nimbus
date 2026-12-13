# storage/ — Layer 1: Storage Engine

**Status: 🟢 complete — implementation, tests, benchmarks, and crash-recovery demo verified.**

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

`key []byte`, `value []byte`, `version/seq uint64` (local WAL order),
`tombstone bool` (marks deletes). Raft tracks separate logical log indices and replicates
delete commands.

## Phase 1 demo target

Benchmark point reads/writes and document numbers. Kill the process mid-write (`kill -9`), restart,
show WAL recovery brings it back to a consistent state with no corruption.

## Decisions specific to this module

- B-tree persistence: rebuild the in-memory index from the WAL on every startup. This keeps the
  on-disk format small and satisfies the required replay path; index persistence can be revisited
  if startup time becomes a problem at larger data volumes.
- Fsync policy: sync the WAL on every mutation before applying it to the index. This prioritizes
  the crash-safety contract over write throughput for Phase 1.

## Session log

*(Append a short note here at the end of each work session — what got done, what's half-finished,
anything the next session/agent needs to know.)*

- 2026-12-12 — Reviewed project scope and repository inventory; `go test ./...` passed. No storage
  implementation changes. Phase 2 remains blocked on the open Raft implementation-depth decision.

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
- 2026-08-28 — Phase 1 accepted after tests, benchmarks, and the crash-recovery demonstration all
  passed. Next work moves to the consensus layer.
- 2026-08-28 — Code review fixed the WAL mutation failure path: partial or unsynced records are
  rolled back before another write is accepted; the store closes if rollback cannot be guaranteed.
- 2026-12-12 — Clarified the `Seq()` comment to reflect its actual local WAL semantics.
  Raft owns its log indices. The L1 interface signatures and implementation are unchanged.
- 2026-12-13 — Fixed header-only torn records, made the 1 GiB key-plus-value
  limit consistent on write and replay, and added an exclusive OS lock before
  replay. Close the first store before opening its directory again. The WAL
  format is unchanged. Recovery now has a test at every byte cut of a record,
  including a subsequent write and second reopen. Three forced writer exits on
  Windows recovered 212, 437 and 658 records with matching sequences. Range
  snapshots share immutable buffers internally and still return copies.
