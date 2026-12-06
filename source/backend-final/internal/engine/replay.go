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
	Price     float64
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
		_, err := ob.placeLimitOrderLocked(operation.Price, order, nil, false, true, false)
		order.reset()
		return err
	}
	pooled := ob.poolLimitOrder(spec)
	var (
		order *Order
		err   error
	)
	if pooled {
		order, err = ob.orderPool.acquireSpec(ob.orderPoolShard, spec)
		if err != nil {
			return err
		}
	} else {
		order = NewOrderWithSpec(spec)
	}
	_, err = ob.placeLimitOrderLocked(operation.Price, order, nil, false, true, false)
	if pooled && (err != nil || order.Limit == nil) {
		ob.releaseOrder(order)
	}
	return err
}

func (ob *Orderbook) replayCancel(operation ReplayOperation) error {
	order := ob.orders[operation.Spec.ID]
	if order == nil {
		return fmt.Errorf("order %d not found", operation.Spec.ID)
	}
	if err := ob.cancelLocked(order, operation.Timestamp); err != nil {
		return err
	}
	ob.releaseOrder(order)
	return nil
}
