// Package storage implements Nimbus's Layer 1: a durable key-value store
// backed by a write-ahead log (WAL) and a B-tree index.
//
// This file defines only the interface — the contract that every layer above
// this one depends on. See docs/INTERFACES.md for why this boundary is frozen
// and CONTEXT.md in this folder for module-specific state and decisions.
package storage

// KV is the interface every layer above the storage engine depends on.
// Implementations must be crash-safe: after Put/Delete returns nil error,
// the change must survive a process crash (WAL entry is durable before ack,
// per FR-STORE-2).
type KV interface {
	// Get returns the value for key. found is false if the key does not
	// exist or has been deleted (tombstoned).
	Get(key []byte) (value []byte, found bool, err error)

	// Put writes key=value durably. Must write a WAL entry before applying
	// the mutation (FR-STORE-2).
	Put(key []byte, value []byte) error

	// Delete marks key as deleted via a tombstone rather than immediately
	// reclaiming space — required so higher layers (Raft replication) can
	// distinguish "never existed" from "deleted" when replaying/replicating.
	Delete(key []byte) error

	// RangeScan returns an iterator over all non-tombstoned keys in
	// [start, end).
	RangeScan(start, end []byte) (Iterator, error)

	// Seq returns the current WAL/version sequence number. This becomes the
	// Raft log index once Layer 2 exists — every mutation must increment it
	// monotonically (SRS §6.1: version/seq).
	Seq() uint64

	// Close flushes and closes the underlying WAL/index files.
	Close() error
}

// Iterator walks a range of keys in order.
type Iterator interface {
	Next() bool
	Key() []byte
	Value() []byte
	Close() error
}

// Open opens (or creates) a KV store rooted at dir, replaying the WAL to
// reach a consistent state before returning (FR-STORE-5).
func Open(dir string) (KV, error)
