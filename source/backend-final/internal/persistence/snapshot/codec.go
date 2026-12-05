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
	snapshotMagic       uint32 = 0x53535843
	snapshotVersionV1   uint16 = 1
	snapshotVersionV2   uint16 = 2
	snapshotHeaderSize  uint16 = 32
	orderSnapshotSizeV1        = 42
	orderSnapshotSizeV2        = 62
	levelHeaderSize            = 21
	maxSnapshotPayload         = 512 << 20
)

var ErrCorruptSnapshot = errors.New("snapshot: corrupt file")

func encodeSnapshot(snapshot Snapshot) ([]byte, error) {
	if err := validateSnapshot(snapshot); err != nil {
		return nil, err
	}
	return encodeSnapshotValidated(snapshot)
}

func encodeSnapshotValidated(snapshot Snapshot) ([]byte, error) {
	levelCount := len(snapshot.Book.Asks) + len(snapshot.Book.Bids)
	orderCount := countOrders(snapshot.Book)
	payloadSize := 6 + len(snapshot.Market) + levelCount*levelHeaderSize + orderCount*orderSnapshotSizeV2
	if payloadSize > maxSnapshotPayload {
		return nil, fmt.Errorf("snapshot: payload too large")
	}

	frame := make([]byte, int(snapshotHeaderSize)+payloadSize)
	binary.LittleEndian.PutUint32(frame[0:4], snapshotMagic)
	binary.LittleEndian.PutUint16(frame[4:6], snapshotVersionV2)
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
	version := binary.LittleEndian.Uint16(frame[4:6])
	switch version {
	case snapshotVersionV1, snapshotVersionV2:
	default:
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
		level, side, next, err := decodeLevel(payload, offset, version)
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
		encodeOrderSnapshotV2(dst[offset:offset+orderSnapshotSizeV2], order)
		offset += orderSnapshotSizeV2
	}
	return offset
}

func decodeLevel(payload []byte, offset int, version uint16) (engine.BookLevel, byte, int, error) {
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
	orderSnapshotSize := orderSnapshotSizeV1
	if version == snapshotVersionV2 {
		orderSnapshotSize = orderSnapshotSizeV2
	}
	if orderCount < 1 || orderCount > (len(payload)-offset)/orderSnapshotSize {
		return engine.BookLevel{}, 0, offset, fmt.Errorf("%w: invalid order count", ErrCorruptSnapshot)
	}
	level.Orders = make([]engine.OrderSnapshot, orderCount)
	for i := 0; i < orderCount; i++ {
		order, err := decodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], version)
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

func encodeOrderSnapshotV2(dst []byte, order engine.OrderSnapshot) {
	binary.LittleEndian.PutUint64(dst[0:8], order.ID.Uint64())
	binary.LittleEndian.PutUint64(dst[8:16], uint64(order.UserID))
	binary.LittleEndian.PutUint64(dst[16:24], math.Float64bits(order.Price))
	binary.LittleEndian.PutUint64(dst[24:32], math.Float64bits(order.Size))
	binary.LittleEndian.PutUint64(dst[32:40], math.Float64bits(order.OriginalSize))
	binary.LittleEndian.PutUint64(dst[40:48], math.Float64bits(order.FilledSize))
	binary.LittleEndian.PutUint64(dst[48:56], uint64(order.Timestamp))
	dst[56] = byte(order.Type)
	dst[57] = byte(order.QuantityUnit)
	dst[58] = byte(order.TimeInForce)
	if order.Bid {
		dst[59] = 1
	}
	dst[60] = byte(order.Status)
	dst[61] = byte(order.TerminationReason)
}

func decodeOrderSnapshot(payload []byte, version uint16) (engine.OrderSnapshot, error) {
	if version == snapshotVersionV1 {
		return decodeOrderSnapshotV1(payload)
	}
	return decodeOrderSnapshotV2(payload)
}

func decodeOrderSnapshotV1(payload []byte) (engine.OrderSnapshot, error) {
	if len(payload) != orderSnapshotSizeV1 || payload[32] > 1 {
		return engine.OrderSnapshot{}, ErrCorruptSnapshot
	}
	status := engine.OrderStatus(payload[33])
	if status != engine.OrderStatusOpen && status != engine.OrderStatusPartiallyFilled {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid order status", ErrCorruptSnapshot)
	}
	size := math.Float64frombits(binary.LittleEndian.Uint64(payload[24:32]))
	return engine.OrderSnapshot{
		ID:                engine.OrderID(binary.LittleEndian.Uint64(payload[0:8])),
		UserID:            int64(binary.LittleEndian.Uint64(payload[8:16])),
		Price:             math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
		Size:              size,
		OriginalSize:      size,
		FilledSize:        0,
		Timestamp:         int64(binary.LittleEndian.Uint64(payload[34:42])),
		Type:              engine.OrderTypeLimit,
		QuantityUnit:      engine.QuantityUnitBase,
		TimeInForce:       engine.TimeInForceGTC,
		Bid:               payload[32] == 1,
		Status:            status,
		TerminationReason: engine.TerminationReasonNone,
	}, nil
}

func decodeOrderSnapshotV2(payload []byte) (engine.OrderSnapshot, error) {
	if len(payload) != orderSnapshotSizeV2 || payload[59] > 1 {
		return engine.OrderSnapshot{}, ErrCorruptSnapshot
	}
	status := engine.OrderStatus(payload[60])
	if status != engine.OrderStatusOpen && status != engine.OrderStatusPartiallyFilled {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid order status", ErrCorruptSnapshot)
	}
	orderType := engine.OrderType(payload[56])
	if orderType != engine.OrderTypeLimit {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid active order type", ErrCorruptSnapshot)
	}
	quantityUnit := engine.QuantityUnit(payload[57])
	if quantityUnit != engine.QuantityUnitBase {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid active quantity unit", ErrCorruptSnapshot)
	}
	timeInForce := engine.TimeInForce(payload[58])
	if timeInForce != engine.TimeInForceGTC {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: invalid active time in force", ErrCorruptSnapshot)
	}
	terminationReason := engine.TerminationReason(payload[61])
	if terminationReason != engine.TerminationReasonNone {
		return engine.OrderSnapshot{}, fmt.Errorf("%w: active order has termination reason", ErrCorruptSnapshot)
	}
	order := engine.OrderSnapshot{
		ID:                engine.OrderID(binary.LittleEndian.Uint64(payload[0:8])),
		UserID:            int64(binary.LittleEndian.Uint64(payload[8:16])),
		Price:             math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
		Size:              math.Float64frombits(binary.LittleEndian.Uint64(payload[24:32])),
		OriginalSize:      math.Float64frombits(binary.LittleEndian.Uint64(payload[32:40])),
		FilledSize:        math.Float64frombits(binary.LittleEndian.Uint64(payload[40:48])),
		Timestamp:         int64(binary.LittleEndian.Uint64(payload[48:56])),
		Type:              orderType,
		QuantityUnit:      quantityUnit,
		TimeInForce:       timeInForce,
		Bid:               payload[59] == 1,
		Status:            status,
		TerminationReason: terminationReason,
	}
	if err := validateOrderSnapshot(order); err != nil {
		return engine.OrderSnapshot{}, err
	}
	return order, nil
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
				if err := validateOrderSnapshot(order); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateOrderSnapshot(order engine.OrderSnapshot) error {
	if order.Status != engine.OrderStatusOpen && order.Status != engine.OrderStatusPartiallyFilled {
		return fmt.Errorf("snapshot: invalid active order status")
	}
	if order.Type != engine.OrderTypeLimit {
		return fmt.Errorf("snapshot: active order is not a limit order")
	}
	if order.QuantityUnit != engine.QuantityUnitBase {
		return fmt.Errorf("snapshot: active order has invalid quantity unit")
	}
	if order.TimeInForce != engine.TimeInForceGTC {
		return fmt.Errorf("snapshot: active order has invalid time in force")
	}
	if order.TerminationReason != engine.TerminationReasonNone {
		return fmt.Errorf("snapshot: active order has termination reason")
	}
	if order.Size <= 0 || math.IsNaN(order.Size) || math.IsInf(order.Size, 0) {
		return fmt.Errorf("snapshot: invalid active order size")
	}
	if order.OriginalSize <= 0 || math.IsNaN(order.OriginalSize) || math.IsInf(order.OriginalSize, 0) {
		return fmt.Errorf("snapshot: invalid active order original size")
	}
	if order.FilledSize < 0 || math.IsNaN(order.FilledSize) || math.IsInf(order.FilledSize, 0) {
		return fmt.Errorf("snapshot: invalid active order filled size")
	}
	if math.Abs(order.OriginalSize-order.FilledSize-order.Size) > 1e-9 {
		return fmt.Errorf("snapshot: invalid active order quantity invariant")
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
