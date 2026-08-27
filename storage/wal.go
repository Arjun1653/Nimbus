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
	walHeaderLen = 25 // sequence(8), flags(1), key length(4), value length(4), CRC32(4), magic(4)
	walMagic     = uint32(0x4E494D42) // "NIMB"
)

type walRecord struct {
	seq       uint64
	key       []byte
	value     []byte
	tombstone bool
}

func encodeRecord(record walRecord) ([]byte, error) {
	if len(record.key) == 0 { return nil, errors.New("storage: empty keys are not supported") }
	if uint64(len(record.key)) > uint64(^uint32(0)) || uint64(len(record.value)) > uint64(^uint32(0)) {
		return nil, errors.New("storage: key or value is too large")
	}
	buf := make([]byte, walHeaderLen+len(record.key)+len(record.value))
	binary.BigEndian.PutUint64(buf[0:8], record.seq)
	if record.tombstone { buf[8] = 1 }
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(record.key)))
	binary.BigEndian.PutUint32(buf[13:17], uint32(len(record.value)))
	binary.BigEndian.PutUint32(buf[21:25], walMagic)
	copy(buf[walHeaderLen:], record.key)
	copy(buf[walHeaderLen+len(record.key):], record.value)
	checksumInput := append(append([]byte(nil), buf[:17]...), buf[walHeaderLen:]...)
	binary.BigEndian.PutUint32(buf[17:21], crc32.ChecksumIEEE(checksumInput))
	return buf, nil
}

func decodeRecord(reader *bufio.Reader) (walRecord, int64, error) {
	header := make([]byte, walHeaderLen)
	n, err := io.ReadFull(reader, header)
	if errors.Is(err, io.EOF) && n == 0 { return walRecord{}, 0, io.EOF }
	if err != nil { return walRecord{}, int64(n), err }
	if binary.BigEndian.Uint32(header[21:25]) != walMagic { return walRecord{}, int64(n), errors.New("storage: invalid WAL magic") }
	keyLen, valueLen := binary.BigEndian.Uint32(header[9:13]), binary.BigEndian.Uint32(header[13:17])
	if keyLen == 0 { return walRecord{}, int64(n), errors.New("storage: WAL record has an empty key") }
	if uint64(keyLen)+uint64(valueLen) > 1<<30 { return walRecord{}, int64(n), errors.New("storage: WAL record is too large") }
	payload := make([]byte, int(keyLen)+int(valueLen))
	m, err := io.ReadFull(reader, payload)
	n += m
	if err != nil { return walRecord{}, int64(n), err }
	checksumInput := append(append([]byte(nil), header[:17]...), payload...)
	if binary.BigEndian.Uint32(header[17:21]) != crc32.ChecksumIEEE(checksumInput) { return walRecord{}, int64(n), errors.New("storage: WAL checksum mismatch") }
	return walRecord{seq: binary.BigEndian.Uint64(header[:8]), tombstone: header[8] == 1, key: payload[:keyLen], value: payload[keyLen:]}, int64(n), nil
}

func replayWAL(file *os.File, apply func(walRecord)) (uint64, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil { return 0, err }
	reader := bufio.NewReader(file)
	var seq uint64
	var goodOffset int64
	for {
		record, bytesRead, err := decodeRecord(reader)
		if errors.Is(err, io.EOF) { break }
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				if err := file.Truncate(goodOffset); err != nil { return 0, fmt.Errorf("truncate incomplete WAL tail: %w", err) }
				if err := file.Sync(); err != nil { return 0, fmt.Errorf("sync truncated WAL: %w", err) }
				break
			}
			return 0, fmt.Errorf("replay WAL at byte %d: %w", goodOffset+bytesRead, err)
		}
		if record.seq <= seq { return 0, fmt.Errorf("replay WAL: non-monotonic sequence %d", record.seq) }
		apply(record)
		seq = record.seq
		goodOffset += bytesRead
	}
	_, err := file.Seek(0, io.SeekEnd)
	return seq, err
}
