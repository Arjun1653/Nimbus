package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

const (
	walFileName  = "wal.log"
	maxPayload   = 1 << 30
	walHeaderLen = 25                 // sequence(8), flags(1), key length(4), value length(4), CRC32(4), magic(4)
	walMagic     = uint32(0x4E494D42) // "NIMB"
)

type walRecord struct {
	seq       uint64
	key       []byte
	value     []byte
	tombstone bool
}

func encodeRecord(record walRecord) ([]byte, error) {
	if len(record.key) == 0 {
		return nil, errors.New("storage: empty keys are not supported")
	}
	if uint64(len(record.key))+uint64(len(record.value)) > maxPayload {
		return nil, errors.New("storage: key or value is too large")
	}
	buf := make([]byte, walHeaderLen+len(record.key)+len(record.value))
	binary.BigEndian.PutUint64(buf[0:8], record.seq)
	if record.tombstone {
		buf[8] = 1
	}
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(record.key)))
	binary.BigEndian.PutUint32(buf[13:17], uint32(len(record.value)))
	binary.BigEndian.PutUint32(buf[21:25], walMagic)
	copy(buf[walHeaderLen:], record.key)
	copy(buf[walHeaderLen+len(record.key):], record.value)
	binary.BigEndian.PutUint32(buf[17:21], recordCRC(buf, buf[walHeaderLen:]))
	return buf, nil
}

func recordCRC(header, payload []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(header[:17]), crc32.IEEETable, payload)
}

func decodeRecord(reader *bufio.Reader, remaining int64) (walRecord, int64, error) {
	header := make([]byte, walHeaderLen)
	n, err := io.ReadFull(reader, header)
	if errors.Is(err, io.EOF) && n == 0 {
		return walRecord{}, 0, io.EOF
	}
	if err != nil {
		return walRecord{}, int64(n), err
	}
	if binary.BigEndian.Uint32(header[21:25]) != walMagic {
		return walRecord{}, int64(n), errors.New("storage: invalid WAL magic")
	}
	keyLen, valueLen := binary.BigEndian.Uint32(header[9:13]), binary.BigEndian.Uint32(header[13:17])
	if keyLen == 0 {
		return walRecord{}, int64(n), errors.New("storage: WAL record has an empty key")
	}
	if uint64(keyLen)+uint64(valueLen) > maxPayload {
		return walRecord{}, int64(n), errors.New("storage: WAL record is too large")
	}
	if header[8] > 1 || (header[8] == 1 && valueLen != 0) {
		return walRecord{}, int64(n), errors.New("storage: invalid WAL flags or tombstone")
	}
	// A complete header followed by zero payload bytes is a torn record too.
	// Check before allocating memory based on a possibly damaged length.
	if remaining-int64(n) < int64(keyLen)+int64(valueLen) {
		return walRecord{}, int64(n), io.ErrUnexpectedEOF
	}
	payload := make([]byte, int(keyLen)+int(valueLen))
	m, err := io.ReadFull(reader, payload)
	n += m
	if err != nil {
		return walRecord{}, int64(n), err
	}
	if binary.BigEndian.Uint32(header[17:21]) != recordCRC(header, payload) {
		return walRecord{}, int64(n), errors.New("storage: WAL checksum mismatch")
	}
	return walRecord{seq: binary.BigEndian.Uint64(header[:8]), tombstone: header[8] == 1, key: payload[:keyLen], value: payload[keyLen:]}, int64(n), nil
}

func replayWAL(file *os.File, apply func(walRecord)) (uint64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	reader := bufio.NewReader(file)
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	var seq uint64
	var goodOffset int64
	for {
		record, bytesRead, err := decodeRecord(reader, info.Size()-goodOffset)
		if errors.Is(err, io.EOF) && bytesRead == 0 {
			break
		}
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				if err := file.Truncate(goodOffset); err != nil {
					return 0, fmt.Errorf("truncate incomplete WAL tail: %w", err)
				}
				if err := file.Sync(); err != nil {
					return 0, fmt.Errorf("sync truncated WAL: %w", err)
				}
				break
			}
			return 0, fmt.Errorf("replay WAL at byte %d: %w", goodOffset+bytesRead, err)
		}
		if record.seq != seq+1 {
			return 0, fmt.Errorf("replay WAL: expected sequence %d, got %d", seq+1, record.seq)
		}
		apply(record)
		seq = record.seq
		goodOffset += bytesRead
	}
	_, err = file.Seek(0, io.SeekEnd)
	return seq, err
}
