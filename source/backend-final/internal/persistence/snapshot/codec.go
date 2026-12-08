package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

const (
	snapshotMagic   uint32 = 0x53535843
	orderRecordSize        = 62
	levelHeaderSize        = 21
)

var ErrCorruptSnapshot = errors.New("snapshot: corrupt file")

func encodeOrderRecord(dst []byte, order engine.OrderSnapshot) {
	binary.LittleEndian.PutUint64(dst[0:8], order.ID.Uint64())
	binary.LittleEndian.PutUint64(dst[8:16], uint64(order.UserID))
	binary.LittleEndian.PutUint64(dst[16:24], uint64(order.Price))
	binary.LittleEndian.PutUint64(dst[24:32], uint64(order.Size))
	binary.LittleEndian.PutUint64(dst[32:40], uint64(order.OriginalSize))
	binary.LittleEndian.PutUint64(dst[40:48], uint64(order.FilledSize))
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

func validateSnapshot(snapshot Snapshot) error {
	if snapshot.PriceScale > fixedpoint.MaxScale ||
		snapshot.QtyScale > fixedpoint.MaxScale ||
		snapshot.QuoteScale > fixedpoint.MaxScale ||
		snapshot.ScaleVersion == 0 {
		return fmt.Errorf("snapshot: invalid scale metadata")
	}
	if snapshot.Market == "" || len(snapshot.Market) > int(^uint16(0)) {
		return fmt.Errorf("snapshot: invalid market")
	}
	if uint64(len(snapshot.Book.Asks))+uint64(len(snapshot.Book.Bids)) > uint64(^uint32(0)) {
		return fmt.Errorf("snapshot: too many levels")
	}
	for _, levels := range [][]engine.BookLevel{snapshot.Book.Asks, snapshot.Book.Bids} {
		for _, level := range levels {
			if len(level.Orders) == 0 || uint64(len(level.Orders)) > uint64(^uint32(0)) {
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
	if order.Size <= 0 {
		return fmt.Errorf("snapshot: invalid active order size")
	}
	if order.OriginalSize <= 0 {
		return fmt.Errorf("snapshot: invalid active order original size")
	}
	if order.FilledSize < 0 {
		return fmt.Errorf("snapshot: invalid active order filled size")
	}
	if order.OriginalSize-order.FilledSize != order.Size {
		return fmt.Errorf("snapshot: invalid active order quantity invariant")
	}
	return nil
}
