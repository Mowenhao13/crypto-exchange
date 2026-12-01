package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	snapshotMagic      uint32 = 0x53535843
	snapshotVersion    uint16 = 1
	snapshotHeaderSize uint16 = 32
	orderSnapshotSize         = 42
	levelHeaderSize           = 21
	maxSnapshotPayload        = 512 << 20
)

var ErrCorruptSnapshot = errors.New("snapshot: corrupt file")

func encodeSnapshot(snapshot Snapshot) ([]byte, error) {
	if err := validateSnapshot(snapshot); err != nil {
		return nil, err
	}

	levelCount := len(snapshot.Book.Asks) + len(snapshot.Book.Bids)
	orderCount := countOrders(snapshot.Book)
	payloadSize := 6 + len(snapshot.Market) + levelCount*levelHeaderSize + orderCount*orderSnapshotSize
	if payloadSize > maxSnapshotPayload {
		return nil, fmt.Errorf("snapshot: payload too large")
	}

	frame := make([]byte, int(snapshotHeaderSize)+payloadSize)
	binary.LittleEndian.PutUint32(frame[0:4], snapshotMagic)
	binary.LittleEndian.PutUint16(frame[4:6], snapshotVersion)
	binary.LittleEndian.PutUint16(frame[6:8], snapshotHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(payloadSize))
	binary.LittleEndian.PutUint64(frame[12:20], snapshot.WALIndex)
	binary.LittleEndian.PutUint64(frame[20:28], uint64(snapshot.Timestamp))

	payload := frame[snapshotHeaderSize:]
	binary.LittleEndian.PutUint16(payload[0:2], uint16(len(snapshot.Market)))
	binary.LittleEndian.PutUint32(payload[2:6], uint32(levelCount))
	offset := 6
	copy(payload[offset:offset+len(snapshot.Market)], snapshot.Market)
	offset += len(snapshot.Market)

	for _, level := range snapshot.Book.Asks {
		offset = encodeLevel(payload, offset, level, false)
	}
	for _, level := range snapshot.Book.Bids {
		offset = encodeLevel(payload, offset, level, true)
	}

	checksum := crc32.Update(0, crc32.IEEETable, frame[:28])
	checksum = crc32.Update(checksum, crc32.IEEETable, payload)
	binary.LittleEndian.PutUint32(frame[28:32], checksum)
	return frame, nil
}

func decodeSnapshot(frame []byte) (Snapshot, error) {
	if len(frame) < int(snapshotHeaderSize) {
		return Snapshot{}, ErrCorruptSnapshot
	}
	if binary.LittleEndian.Uint32(frame[0:4]) != snapshotMagic {
		return Snapshot{}, fmt.Errorf("%w: magic mismatch", ErrCorruptSnapshot)
	}
	if binary.LittleEndian.Uint16(frame[4:6]) != snapshotVersion {
		return Snapshot{}, fmt.Errorf("%w: unsupported version", ErrCorruptSnapshot)
	}
	if binary.LittleEndian.Uint16(frame[6:8]) != snapshotHeaderSize {
		return Snapshot{}, fmt.Errorf("%w: header size mismatch", ErrCorruptSnapshot)
	}
	payloadSize := binary.LittleEndian.Uint32(frame[8:12])
	if payloadSize > maxSnapshotPayload || len(frame) != int(snapshotHeaderSize)+int(payloadSize) {
		return Snapshot{}, fmt.Errorf("%w: payload size mismatch", ErrCorruptSnapshot)
	}
	payload := frame[snapshotHeaderSize:]
	checksum := crc32.Update(0, crc32.IEEETable, frame[:28])
	checksum = crc32.Update(checksum, crc32.IEEETable, payload)
	if checksum != binary.LittleEndian.Uint32(frame[28:32]) {
		return Snapshot{}, fmt.Errorf("%w: checksum mismatch", ErrCorruptSnapshot)
	}
	if len(payload) < 6 {
		return Snapshot{}, ErrCorruptSnapshot
	}

	snapshot := Snapshot{
		WALIndex:  binary.LittleEndian.Uint64(frame[12:20]),
		Timestamp: int64(binary.LittleEndian.Uint64(frame[20:28])),
	}
	marketLen := int(binary.LittleEndian.Uint16(payload[0:2]))
	levelCount := int(binary.LittleEndian.Uint32(payload[2:6]))
	offset := 6
	if marketLen == 0 || len(payload) < offset+marketLen {
		return Snapshot{}, fmt.Errorf("%w: invalid market", ErrCorruptSnapshot)
	}
	snapshot.Market = string(payload[offset : offset+marketLen])
	offset += marketLen
	if levelCount < 0 || levelCount > len(payload)/levelHeaderSize {
		return Snapshot{}, fmt.Errorf("%w: invalid level count", ErrCorruptSnapshot)
	}

	snapshot.Book.Asks = make([]engine.BookLevel, 0, levelCount)
	snapshot.Book.Bids = make([]engine.BookLevel, 0, levelCount)
	for i := 0; i < levelCount; i++ {
		level, side, next, err := decodeLevel(payload, offset)
		if err != nil {
			return Snapshot{}, err
		}
		offset = next
		if side == 0 {
			snapshot.Book.Asks = append(snapshot.Book.Asks, level)
		} else {
			snapshot.Book.Bids = append(snapshot.Book.Bids, level)
		}
	}
	if offset != len(payload) {
		return Snapshot{}, fmt.Errorf("%w: trailing payload bytes", ErrCorruptSnapshot)
	}
	if err := validateSnapshot(snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("%w: %v", ErrCorruptSnapshot, err)
	}
	return snapshot, nil
}

func encodeLevel(dst []byte, offset int, level engine.BookLevel, bid bool) int {
	if bid {
		dst[offset] = 1
	}
	binary.LittleEndian.PutUint64(dst[offset+1:offset+9], math.Float64bits(level.Price))
	binary.LittleEndian.PutUint64(dst[offset+9:offset+17], math.Float64bits(level.TotalVolume))
	binary.LittleEndian.PutUint32(dst[offset+17:offset+21], uint32(len(level.Orders)))
	offset += levelHeaderSize
	for _, order := range level.Orders {
		encodeOrderSnapshot(dst[offset:offset+orderSnapshotSize], order)
		offset += orderSnapshotSize
	}
	return offset
}

func decodeLevel(payload []byte, offset int) (engine.BookLevel, byte, int, error) {
	if len(payload)-offset < levelHeaderSize {
		return engine.BookLevel{}, 0, offset, ErrCorruptSnapshot
	}
	side := payload[offset]
	if side > 1 {
		return engine.BookLevel{}, 0, offset, fmt.Errorf("%w: invalid side", ErrCorruptSnapshot)
	}
	level := engine.BookLevel{
		Price:       math.Float64frombits(binary.LittleEndian.Uint64(payload[offset+1 : offset+9])),
		TotalVolume: math.Float64frombits(binary.LittleEndian.Uint64(payload[offset+9 : offset+17])),
	}
	orderCount := int(binary.LittleEndian.Uint32(payload[offset+17 : offset+21]))
	offset += levelHeaderSize
	if orderCount < 1 || orderCount > (len(payload)-offset)/orderSnapshotSize {
		return engine.BookLevel{}, 0, offset, fmt.Errorf("%w: invalid order count", ErrCorruptSnapshot)
	}
	level.Orders = make([]engine.OrderSnapshot, orderCount)
	for i := 0; i < orderCount; i++ {
		order, err := decodeOrderSnapshot(payload[offset : offset+orderSnapshotSize])
		if err != nil {
			return engine.BookLevel{}, 0, offset, err
		}
		if order.Bid != (side == 1) || order.Price != level.Price {
			return engine.BookLevel{}, 0, offset, fmt.Errorf("%w: order level mismatch", ErrCorruptSnapshot)
		}
		level.Orders[i] = order
		offset += orderSnapshotSize
	}
	return level, side, offset, nil
}

func encodeOrderSnapshot(dst []byte, order engine.OrderSnapshot) {
	binary.LittleEndian.PutUint64(dst[0:8], order.ID.Uint64())
	binary.LittleEndian.PutUint64(dst[8:16], uint64(order.UserID))
	binary.LittleEndian.PutUint64(dst[16:24], math.Float64bits(order.Price))
	binary.LittleEndian.PutUint64(dst[24:32], math.Float64bits(order.Size))
	if order.Bid {
		dst[32] = 1
	}
	dst[33] = byte(order.Status)
	binary.LittleEndian.PutUint64(dst[34:42], uint64(order.Timestamp))
}

func decodeOrderSnapshot(payload []byte) (engine.OrderSnapshot, error) {
	if payload[32] > 1 {
		return engine.OrderSnapshot{}, ErrCorruptSnapshot
	}
	status := engine.OrderStatus(payload[33])
	if status != engine.OrderStatusOpen && status != engine.OrderStatusPartiallyFilled {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid order status", ErrCorruptSnapshot)
	}
	return engine.OrderSnapshot{
		ID:        engine.OrderID(binary.LittleEndian.Uint64(payload[0:8])),
		UserID:    int64(binary.LittleEndian.Uint64(payload[8:16])),
		Price:     math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
		Size:      math.Float64frombits(binary.LittleEndian.Uint64(payload[24:32])),
		Bid:       payload[32] == 1,
		Status:    status,
		Timestamp: int64(binary.LittleEndian.Uint64(payload[34:42])),
	}, nil
}

func validateSnapshot(snapshot Snapshot) error {
	if snapshot.Market == "" || len(snapshot.Market) > math.MaxUint16 {
		return fmt.Errorf("snapshot: invalid market")
	}
	if len(snapshot.Book.Asks)+len(snapshot.Book.Bids) > math.MaxUint32 {
		return fmt.Errorf("snapshot: too many levels")
	}
	for _, levels := range [][]engine.BookLevel{snapshot.Book.Asks, snapshot.Book.Bids} {
		for _, level := range levels {
			if len(level.Orders) == 0 || len(level.Orders) > math.MaxUint32 {
				return fmt.Errorf("snapshot: invalid level order count")
			}
			for _, order := range level.Orders {
				if order.ID == 0 {
					return fmt.Errorf("snapshot: zero order ID")
				}
			}
		}
	}
	return nil
}

func countOrders(book engine.BookSnapshot) int {
	count := 0
	for _, level := range book.Asks {
		count += len(level.Orders)
	}
	for _, level := range book.Bids {
		count += len(level.Orders)
	}
	return count
}
