package engine

import "fmt"

type ReplayOperationKind uint8

const (
	ReplayPlaceLimit ReplayOperationKind = iota + 1
	ReplayPlaceMarket
	ReplayCancel
	ReplayMove
)

// ReplayOperation is a command already validated and authorized by the WAL
// sequencer. ReplayBatch applies a group under one orderbook write lock.
type ReplayOperation struct {
	Kind      ReplayOperationKind
	Price     PriceTicks
	Spec      OrderSpec
	Timestamp int64
}

func (ob *Orderbook) ReplayBatch(operations []ReplayOperation) error {
	ob.lockWrite()
	defer ob.unlockWrite()

	for i, operation := range operations {
		var err error
		switch operation.Kind {
		case ReplayPlaceLimit:
			err = ob.replayPlaceLimit(operation)
		case ReplayPlaceMarket:
			order := &ob.scratchOrder
			applyOrderSpec(order, operation.Spec)
			_, err = ob.placeMarketOrderLocked(order)
			order.reset()
		case ReplayCancel:
			err = ob.replayCancel(operation)
		case ReplayMove:
			_, err = ob.moveOrderLocked(
				operation.Spec.ID,
				operation.Price,
				operation.Spec.Size,
				operation.Timestamp,
				false,
			)
		default:
			err = fmt.Errorf("unknown replay operation kind %d", operation.Kind)
		}
		if err != nil {
			return fmt.Errorf("replay operation %d: %w", i, err)
		}
	}
	return nil
}

func (ob *Orderbook) replayPlaceLimit(operation ReplayOperation) error {
	spec := operation.Spec
	if spec.TimeInForce == TimeInForceIOC || spec.TimeInForce == TimeInForceFOK {
		order := &ob.scratchOrder
		applyOrderSpec(order, spec)
		_, err := ob.placeLimitOrderLocked(
			operation.Price,
			order,
			invalidIdx,
			invalidIdx,
			false,
			true,
			false,
		)
		order.reset()
		return err
	}
	orderIdx, order, err := ob.acquireOrder(spec)
	if err != nil {
		return err
	}
	_, err = ob.placeLimitOrderLocked(
		operation.Price,
		order,
		orderIdx,
		invalidIdx,
		false,
		true,
		false,
	)
	if err != nil || order.limitIdx == invalidIdx {
		ob.releaseOrderIdx(orderIdx)
	}
	return err
}

func (ob *Orderbook) replayCancel(operation ReplayOperation) error {
	orderIdx, ok := ob.orders[operation.Spec.ID]
	if !ok {
		return fmt.Errorf("order %d not found: %w", operation.Spec.ID, ErrOrderNotFound)
	}
	order := ob.orderAt(orderIdx)
	if order == nil {
		return fmt.Errorf("order %d has invalid arena slot", operation.Spec.ID)
	}
	if _, err := ob.cancelLocked(orderIdx, order, operation.Timestamp); err != nil {
		return err
	}
	ob.releaseOrderIdx(orderIdx)
	return nil
}
