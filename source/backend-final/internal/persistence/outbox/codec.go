package outbox

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	eventEncodingVersion  uint8 = 1
	orderSnapshotSize           = 42
	tradePayloadSize            = orderSnapshotSize*2 + 8 + 8 + 1 + 8
	orderStatePayloadSize       = orderSnapshotSize + 8
)

var ErrInvalidEventEncoding = errors.New("outbox: invalid event encoding")

func encodeEvent(event engine.Event) ([]byte, error) {
	if err := validateEvent(event); err != nil {
		return nil, err
	}

	marketLen := len(event.Market)
	var payloadSize int
	switch event.Kind {
	case engine.EventKindOrderState:
		payloadSize = orderStatePayloadSize
	case engine.EventKindTrade:
		payloadSize = tradePayloadSize
	default:
		return nil, fmt.Errorf("%w: unknown event kind %d", ErrInvalidEventEncoding, event.Kind)
	}

	payload := make([]byte, 12+marketLen+payloadSize)
	payload[0] = eventEncodingVersion
	payload[1] = byte(event.Kind)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(marketLen))
	binary.LittleEndian.PutUint64(payload[4:12], event.Sequence)
	copy(payload[12:12+marketLen], event.Market)

	offset := 12 + marketLen
	switch event.Kind {
	case engine.EventKindOrderState:
		encodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], event.Order.Order)
		binary.LittleEndian.PutUint64(payload[offset+orderSnapshotSize:], uint64(event.Order.Timestamp))
	case engine.EventKindTrade:
		encodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], event.Trade.AskOrder)
		offset += orderSnapshotSize
		encodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], event.Trade.BidOrder)
		offset += orderSnapshotSize
		binary.LittleEndian.PutUint64(payload[offset:offset+8], math.Float64bits(event.Trade.Size))
		binary.LittleEndian.PutUint64(payload[offset+8:offset+16], math.Float64bits(event.Trade.Price))
		if event.Trade.AggressorBid {
			payload[offset+16] = 1
		}
		binary.LittleEndian.PutUint64(payload[offset+17:offset+25], uint64(event.Trade.Timestamp))
	}
	return payload, nil
}

func decodeEvent(payload []byte) (engine.Event, error) {
	const envelopeSize = 12
	if len(payload) < envelopeSize || payload[0] != eventEncodingVersion {
		return engine.Event{}, ErrInvalidEventEncoding
	}
	marketLen := int(binary.LittleEndian.Uint16(payload[2:4]))
	if len(payload) < envelopeSize+marketLen {
		return engine.Event{}, ErrInvalidEventEncoding
	}

	event := engine.Event{
		Sequence: binary.LittleEndian.Uint64(payload[4:12]),
		Market:   string(payload[envelopeSize : envelopeSize+marketLen]),
		Kind:     engine.EventKind(payload[1]),
	}
	offset := envelopeSize + marketLen

	switch event.Kind {
	case engine.EventKindOrderState:
		if len(payload) != offset+orderStatePayloadSize {
			return engine.Event{}, ErrInvalidEventEncoding
		}
		order, err := decodeOrderSnapshot(payload[offset : offset+orderSnapshotSize])
		if err != nil {
			return engine.Event{}, err
		}
		event.Order.Order = order
		event.Order.Timestamp = int64(binary.LittleEndian.Uint64(payload[offset+orderSnapshotSize:]))
	case engine.EventKindTrade:
		if len(payload) != offset+tradePayloadSize {
			return engine.Event{}, ErrInvalidEventEncoding
		}
		askOrder, err := decodeOrderSnapshot(payload[offset : offset+orderSnapshotSize])
		if err != nil {
			return engine.Event{}, err
		}
		event.Trade.AskOrder = askOrder
		offset += orderSnapshotSize
		bidOrder, err := decodeOrderSnapshot(payload[offset : offset+orderSnapshotSize])
		if err != nil {
			return engine.Event{}, err
		}
		event.Trade.BidOrder = bidOrder
		offset += orderSnapshotSize
		event.Trade.Size = math.Float64frombits(binary.LittleEndian.Uint64(payload[offset : offset+8]))
		event.Trade.Price = math.Float64frombits(binary.LittleEndian.Uint64(payload[offset+8 : offset+16]))
		if payload[offset+16] > 1 {
			return engine.Event{}, ErrInvalidEventEncoding
		}
		event.Trade.AggressorBid = payload[offset+16] == 1
		event.Trade.Timestamp = int64(binary.LittleEndian.Uint64(payload[offset+17 : offset+25]))
	default:
		return engine.Event{}, ErrInvalidEventEncoding
	}

	if err := validateEvent(event); err != nil {
		return engine.Event{}, fmt.Errorf("%w: %v", ErrInvalidEventEncoding, err)
	}
	return event, nil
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
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	status := engine.OrderStatus(payload[33])
	if !validOrderStatus(status) {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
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

func validateEvent(event engine.Event) error {
	if event.Market == "" {
		return fmt.Errorf("%w: market is empty", ErrInvalidEventEncoding)
	}
	if len(event.Market) > math.MaxUint16 {
		return fmt.Errorf("%w: market is too long", ErrInvalidEventEncoding)
	}
	if event.Sequence == 0 {
		return fmt.Errorf("%w: event sequence is zero", ErrInvalidEventEncoding)
	}
	switch event.Kind {
	case engine.EventKindOrderState:
		if event.Order.Order.ID == 0 {
			return fmt.Errorf("%w: order state ID is zero", ErrInvalidEventEncoding)
		}
		if event.Trade != (engine.TradeEvent{}) {
			return fmt.Errorf("%w: order state event carries trade payload", ErrInvalidEventEncoding)
		}
	case engine.EventKindTrade:
		if event.Trade.AskOrder.ID == 0 || event.Trade.BidOrder.ID == 0 {
			return fmt.Errorf("%w: trade order ID is zero", ErrInvalidEventEncoding)
		}
		if event.Order != (engine.OrderStateEvent{}) {
			return fmt.Errorf("%w: trade event carries order state payload", ErrInvalidEventEncoding)
		}
		if event.Trade.Size <= 0 || math.IsNaN(event.Trade.Size) || math.IsInf(event.Trade.Size, 0) {
			return fmt.Errorf("%w: trade size is invalid", ErrInvalidEventEncoding)
		}
		if event.Trade.Price <= 0 || math.IsNaN(event.Trade.Price) || math.IsInf(event.Trade.Price, 0) {
			return fmt.Errorf("%w: trade price is invalid", ErrInvalidEventEncoding)
		}
	default:
		return fmt.Errorf("%w: unknown event kind %d", ErrInvalidEventEncoding, event.Kind)
	}
	return nil
}

func validOrderStatus(status engine.OrderStatus) bool {
	return status <= engine.OrderStatusAccepted
}
