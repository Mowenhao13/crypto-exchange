package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
)

const (
	recordMagic      uint32 = 0x4c575843
	recordVersion    uint16 = 1
	recordHeaderSize uint16 = 32
	maxPayloadSize          = 64 << 20
)

var (
	ErrCorrupt         = errors.New("wal: corrupt record")
	ErrIncompleteTail  = errors.New("wal: incomplete tail record")
	ErrPayloadTooLarge = errors.New("wal: payload too large")
)

// Record is one durable WAL entry.
type Record struct {
	Index     uint64
	Timestamp int64
	Data      []byte
}

func appendRecord(dst []byte, index uint64, timestamp int64, payload []byte) ([]byte, error) {
	if len(payload) > maxPayloadSize {
		return dst, ErrPayloadTooLarge
	}

	start := len(dst)
	size := int(recordHeaderSize) + len(payload)
	dst = slices.Grow(dst, size)
	dst = dst[:start+size]
	frame := dst[start:]
	binary.LittleEndian.PutUint32(frame[0:4], recordMagic)
	binary.LittleEndian.PutUint16(frame[4:6], recordVersion)
	binary.LittleEndian.PutUint16(frame[6:8], recordHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint64(frame[12:20], index)
	binary.LittleEndian.PutUint64(frame[20:28], uint64(timestamp))
	copy(frame[recordHeaderSize:], payload)

	checksum := crc32.Update(0, crc32.IEEETable, frame[:28])
	checksum = crc32.Update(checksum, crc32.IEEETable, payload)
	binary.LittleEndian.PutUint32(frame[28:32], checksum)
	return dst, nil
}

func readRecord(r io.Reader) (Record, int64, error) {
	var header [recordHeaderSize]byte
	n, err := io.ReadFull(r, header[:])
	if err == io.EOF && n == 0 {
		return Record{}, 0, io.EOF
	}
	if err != nil {
		return Record{}, int64(n), fmt.Errorf("%w: header: %v", ErrIncompleteTail, err)
	}

	if binary.LittleEndian.Uint32(header[0:4]) != recordMagic {
		return Record{}, int64(n), fmt.Errorf("%w: magic mismatch", ErrCorrupt)
	}
	if binary.LittleEndian.Uint16(header[4:6]) != recordVersion {
		return Record{}, int64(n), fmt.Errorf("%w: unsupported version %d", ErrCorrupt, binary.LittleEndian.Uint16(header[4:6]))
	}
	if binary.LittleEndian.Uint16(header[6:8]) != recordHeaderSize {
		return Record{}, int64(n), fmt.Errorf("%w: header size %d", ErrCorrupt, binary.LittleEndian.Uint16(header[6:8]))
	}

	payloadSize := binary.LittleEndian.Uint32(header[8:12])
	if payloadSize > maxPayloadSize {
		return Record{}, int64(n), fmt.Errorf("%w: payload size %d", ErrCorrupt, payloadSize)
	}

	payload := make([]byte, payloadSize)
	read, err := io.ReadFull(r, payload)
	if err != nil {
		return Record{}, int64(n + read), fmt.Errorf("%w: payload: %v", ErrIncompleteTail, err)
	}

	checksum := crc32.Update(0, crc32.IEEETable, header[:28])
	checksum = crc32.Update(checksum, crc32.IEEETable, payload)
	if checksum != binary.LittleEndian.Uint32(header[28:32]) {
		return Record{}, int64(n + read), fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}

	return Record{
		Index:     binary.LittleEndian.Uint64(header[12:20]),
		Timestamp: int64(binary.LittleEndian.Uint64(header[20:28])),
		Data:      payload,
	}, int64(n + read), nil
}
