package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type store struct {
	mu     sync.RWMutex
	index  *btree
	wal    *os.File
	seq    uint64
	closed bool
}

var _ KV = (*store)(nil)

func Open(dir string) (KV, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}
	file, err := os.OpenFile(filepath.Join(dir, walFileName), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	// Replay may truncate a torn write, so exclude other writers before reading.
	if err := lockWAL(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("lock WAL for exclusive use: %w", err)
	}
	s := &store{index: newBTree(), wal: file}
	s.seq, err = replayWAL(file, func(r walRecord) {
		s.index.set(item{key: r.key, value: r.value, tombstone: r.tombstone})
	})
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return s, nil
}

func (s *store) Get(key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, errors.New("storage: empty keys are not supported")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false, errors.New("storage: store is closed")
	}
	v, found := s.index.get(key)
	if !found || v.tombstone {
		return nil, false, nil
	}
	return bytes.Clone(v.value), true, nil
}

func (s *store) Put(key, value []byte) error { return s.mutate(key, value, false) }
func (s *store) Delete(key []byte) error     { return s.mutate(key, nil, true) }

func (s *store) mutate(key, value []byte, tombstone bool) error {
	if len(key) == 0 {
		return errors.New("storage: empty keys are not supported")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("storage: store is closed")
	}
	if uint64(len(key))+uint64(len(value)) > maxPayload {
		return errors.New("storage: WAL record is too large")
	}
	record := walRecord{seq: s.seq + 1, key: bytes.Clone(key), value: bytes.Clone(value), tombstone: tombstone}
	encoded, err := encodeRecord(record)
	if err != nil {
		return err
	}
	offset, err := s.wal.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("position WAL: %w", err)
	}
	written, err := s.wal.Write(encoded)
	if err != nil {
		return s.abortMutation(offset, fmt.Errorf("append WAL: %w", err))
	}
	if written != len(encoded) {
		return s.abortMutation(offset, fmt.Errorf("append WAL: %w", io.ErrShortWrite))
	}
	if err := s.wal.Sync(); err != nil {
		return s.abortMutation(offset, fmt.Errorf("sync WAL: %w", err))
	}
	s.index.set(item{key: record.key, value: record.value, tombstone: record.tombstone})
	s.seq = record.seq
	return nil
}

func (s *store) abortMutation(offset int64, cause error) error {
	if err := s.wal.Truncate(offset); err != nil {
		s.closed = true
		_ = s.wal.Close()
		return fmt.Errorf("%w; rollback WAL: %v; store closed", cause, err)
	}
	if err := s.wal.Sync(); err != nil {
		s.closed = true
		_ = s.wal.Close()
		return fmt.Errorf("%w; sync rollback WAL: %v; store closed", cause, err)
	}
	if _, err := s.wal.Seek(0, io.SeekEnd); err != nil {
		s.closed = true
		_ = s.wal.Close()
		return fmt.Errorf("%w; reposition WAL: %v; store closed", cause, err)
	}
	return cause
}

func (s *store) RangeScan(start, end []byte) (Iterator, error) {
	if len(end) > 0 && bytes.Compare(start, end) > 0 {
		return nil, errors.New("storage: range start is after end")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, errors.New("storage: store is closed")
	}
	return &iterator{items: s.index.rangeItems(start, end), pos: -1}, nil
}

func (s *store) Seq() uint64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.seq }

func (s *store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if err := s.wal.Sync(); err != nil {
		_ = s.wal.Close()
		return fmt.Errorf("sync WAL on close: %w", err)
	}
	return s.wal.Close()
}

type iterator struct {
	items  []item
	pos    int
	closed bool
}

func (it *iterator) Next() bool {
	if it.closed || it.pos+1 >= len(it.items) {
		return false
	}
	it.pos++
	return true
}
func (it *iterator) Key() []byte {
	if it.pos < 0 || it.pos >= len(it.items) {
		return nil
	}
	return bytes.Clone(it.items[it.pos].key)
}
func (it *iterator) Value() []byte {
	if it.pos < 0 || it.pos >= len(it.items) {
		return nil
	}
	return bytes.Clone(it.items[it.pos].value)
}
func (it *iterator) Close() error { it.closed = true; it.items = nil; return nil }

var _ Iterator = (*iterator)(nil)
