package outbox

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	eventEncodingVersionV1 uint8 = 1
	eventEncodingVersionV2 uint8 = 2
	eventEncodingVersionV3 uint8 = 3

	orderSnapshotSizeV1 = 42
	orderSnapshotSizeV2 = 62

	tradePayloadSizeV1 = orderSnapshotSizeV1*2 + 8 + 8 + 1 + 8
	tradePayloadSizeV2 = orderSnapshotSizeV2*2 + 8 + 8 + 1 + 8
	tradePayloadSizeV3 = orderSnapshotSizeV2*2 + 8 + 8 + 8 + 1 + 8

	orderStatePayloadSizeV1 = orderSnapshotSizeV1 + 8
	orderStatePayloadSizeV2 = orderSnapshotSizeV2 + 8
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
		payloadSize = orderStatePayloadSizeV2
	case engine.EventKindTrade:
		payloadSize = tradePayloadSizeV3
	default:
		return nil, fmt.Errorf("%w: unknown event kind %d", ErrInvalidEventEncoding, event.Kind)
	}

	payload := make([]byte, 12+marketLen+payloadSize)
	payload[0] = eventEncodingVersionV3
	payload[1] = byte(event.Kind)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(marketLen))
	binary.LittleEndian.PutUint64(payload[4:12], event.Sequence)
	copy(payload[12:12+marketLen], event.Market)

	offset := 12 + marketLen
	switch event.Kind {
	case engine.EventKindOrderState:
		encodeOrderSnapshotV2(payload[offset:offset+orderSnapshotSizeV2], event.Order.Order)
		binary.LittleEndian.PutUint64(payload[offset+orderSnapshotSizeV2:], uint64(event.Order.Timestamp))
	case engine.EventKindTrade:
		if event.Trade.TradeID == 0 {
			return nil, fmt.Errorf("%w: trade ID is zero", ErrInvalidEventEncoding)
		}
		encodeOrderSnapshotV2(payload[offset:offset+orderSnapshotSizeV2], event.Trade.AskOrder)
		offset += orderSnapshotSizeV2
		encodeOrderSnapshotV2(payload[offset:offset+orderSnapshotSizeV2], event.Trade.BidOrder)
		offset += orderSnapshotSizeV2
		binary.LittleEndian.PutUint64(payload[offset:offset+8], event.Trade.TradeID)
		binary.LittleEndian.PutUint64(payload[offset+8:offset+16], math.Float64bits(event.Trade.Size))
		binary.LittleEndian.PutUint64(payload[offset+16:offset+24], math.Float64bits(event.Trade.Price))
		if event.Trade.AggressorBid {
			payload[offset+24] = 1
		}
		binary.LittleEndian.PutUint64(payload[offset+25:offset+33], uint64(event.Trade.Timestamp))
	}
	return payload, nil
}

func decodeEvent(payload []byte) (engine.Event, error) {
	const envelopeSize = 12
	if len(payload) < envelopeSize {
		return engine.Event{}, ErrInvalidEventEncoding
	}
	version := payload[0]
	var orderSnapshotSize, orderStatePayloadSize, tradePayloadSize int
	switch version {
	case eventEncodingVersionV1:
		orderSnapshotSize = orderSnapshotSizeV1
		orderStatePayloadSize = orderStatePayloadSizeV1
		tradePayloadSize = tradePayloadSizeV1
	case eventEncodingVersionV2:
		orderSnapshotSize = orderSnapshotSizeV2
		orderStatePayloadSize = orderStatePayloadSizeV2
		tradePayloadSize = tradePayloadSizeV2
	case eventEncodingVersionV3:
		orderSnapshotSize = orderSnapshotSizeV2
		orderStatePayloadSize = orderStatePayloadSizeV2
		tradePayloadSize = tradePayloadSizeV3
	default:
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
		order, err := decodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], version)
		if err != nil {
			return engine.Event{}, err
		}
		event.Order.Order = order
		event.Order.Timestamp = int64(binary.LittleEndian.Uint64(payload[offset+orderSnapshotSize:]))
	case engine.EventKindTrade:
		if len(payload) != offset+tradePayloadSize {
			return engine.Event{}, ErrInvalidEventEncoding
		}
		askOrder, err := decodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], version)
		if err != nil {
			return engine.Event{}, err
		}
		event.Trade.AskOrder = askOrder
		offset += orderSnapshotSize
		bidOrder, err := decodeOrderSnapshot(payload[offset:offset+orderSnapshotSize], version)
		if err != nil {
			return engine.Event{}, err
		}
		event.Trade.BidOrder = bidOrder
		offset += orderSnapshotSize
		if version == eventEncodingVersionV3 {
			event.Trade.TradeID = binary.LittleEndian.Uint64(payload[offset : offset+8])
			offset += 8
		}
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

func decodeOrderSnapshot(payload []byte, version uint8) (engine.OrderSnapshot, error) {
	switch version {
	case eventEncodingVersionV1:
		return decodeOrderSnapshotV1(payload)
	case eventEncodingVersionV2:
		return decodeOrderSnapshotV2(payload)
	case eventEncodingVersionV3:
		return decodeOrderSnapshotV2(payload)
	default:
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
}

func decodeOrderSnapshotV1(payload []byte) (engine.OrderSnapshot, error) {
	if len(payload) != orderSnapshotSizeV1 || payload[32] > 1 {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	status := engine.OrderStatus(payload[33])
	if !validOrderStatus(status) {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	return engine.OrderSnapshot{
		ID:                engine.OrderID(binary.LittleEndian.Uint64(payload[0:8])),
		UserID:            int64(binary.LittleEndian.Uint64(payload[8:16])),
		Price:             math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
		Size:              math.Float64frombits(binary.LittleEndian.Uint64(payload[24:32])),
		OriginalSize:      math.Float64frombits(binary.LittleEndian.Uint64(payload[24:32])),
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
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	status := engine.OrderStatus(payload[60])
	if !validOrderStatus(status) {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	orderType := engine.OrderType(payload[56])
	if orderType != 0 && orderType != engine.OrderTypeLimit && orderType != engine.OrderTypeMarket {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	quantityUnit := engine.QuantityUnit(payload[57])
	if quantityUnit != 0 && quantityUnit != engine.QuantityUnitBase && quantityUnit != engine.QuantityUnitQuote {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	timeInForce := engine.TimeInForce(payload[58])
	if timeInForce != 0 &&
		timeInForce != engine.TimeInForceGTC &&
		timeInForce != engine.TimeInForceIOC &&
		timeInForce != engine.TimeInForceFOK {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	terminationReason := engine.TerminationReason(payload[61])
	if !validTerminationReason(terminationReason) {
		return engine.OrderSnapshot{}, ErrInvalidEventEncoding
	}
	return engine.OrderSnapshot{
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
		if err := validateOrderSnapshot(event.Order.Order); err != nil {
			return err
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
		if err := validateOrderSnapshot(event.Trade.AskOrder); err != nil {
			return err
		}
		if err := validateOrderSnapshot(event.Trade.BidOrder); err != nil {
			return err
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

func validateOrderSnapshot(order engine.OrderSnapshot) error {
	if order.OriginalSize < 0 || math.IsNaN(order.OriginalSize) || math.IsInf(order.OriginalSize, 0) {
		return fmt.Errorf("%w: order original size is invalid", ErrInvalidEventEncoding)
	}
	if order.Size < 0 || math.IsNaN(order.Size) || math.IsInf(order.Size, 0) {
		return fmt.Errorf("%w: order remaining size is invalid", ErrInvalidEventEncoding)
	}
	if order.FilledSize < 0 || math.IsNaN(order.FilledSize) || math.IsInf(order.FilledSize, 0) {
		return fmt.Errorf("%w: order filled size is invalid", ErrInvalidEventEncoding)
	}
	if order.OriginalSize > 0 && math.Abs(order.OriginalSize-order.FilledSize-order.Size) > 1e-9 {
		return fmt.Errorf("%w: order quantity invariant is invalid", ErrInvalidEventEncoding)
	}
	if order.Type != 0 && order.Type != engine.OrderTypeLimit && order.Type != engine.OrderTypeMarket {
		return fmt.Errorf("%w: order type is invalid", ErrInvalidEventEncoding)
	}
	if order.QuantityUnit != 0 &&
		order.QuantityUnit != engine.QuantityUnitBase &&
		order.QuantityUnit != engine.QuantityUnitQuote {
		return fmt.Errorf("%w: order quantity unit is invalid", ErrInvalidEventEncoding)
	}
	if order.TimeInForce != 0 &&
		order.TimeInForce != engine.TimeInForceGTC &&
		order.TimeInForce != engine.TimeInForceIOC &&
		order.TimeInForce != engine.TimeInForceFOK {
		return fmt.Errorf("%w: order time in force is invalid", ErrInvalidEventEncoding)
	}
	if !validOrderStatus(order.Status) {
		return fmt.Errorf("%w: order status is invalid", ErrInvalidEventEncoding)
	}
	if !validTerminationReason(order.TerminationReason) {
		return fmt.Errorf("%w: order termination reason is invalid", ErrInvalidEventEncoding)
	}
	return nil
}

func validOrderStatus(status engine.OrderStatus) bool {
	return status <= engine.OrderStatusRejected
}

func validTerminationReason(reason engine.TerminationReason) bool {
	return reason <= engine.TerminationReasonLotSizeRemainder
}
