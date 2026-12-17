package trade

import (
	"context"
	"fmt"
)

type MarketTradeWriter interface {
	InsertMarketTrades(context.Context, []MarketTrade) error
}

type UserTradeWriter interface {
	InsertUserTrades(context.Context, []UserTrade) error
}

type MarketTradeHandler struct {
	writer MarketTradeWriter
	gate   *EpochGate
}

func NewMarketTradeHandler(writer MarketTradeWriter) (*MarketTradeHandler, error) {
	return NewMarketTradeHandlerWithEpochGate(writer, nil)
}

// NewMarketTradeHandlerWithEpochGate adds a per-shard epoch watermark on the
// asynchronous persistence path. Events from an older committed epoch are
// rejected before the writer is called.
func NewMarketTradeHandlerWithEpochGate(writer MarketTradeWriter, gate *EpochGate) (*MarketTradeHandler, error) {
	if writer == nil {
		return nil, fmt.Errorf("trade: market trade writer is required")
	}
	return &MarketTradeHandler{writer: writer, gate: gate}, nil
}

func (h *MarketTradeHandler) HandleBatch(ctx context.Context, events []Event) error {
	if err := h.gate.Check(events); err != nil {
		return err
	}
	trades := make([]MarketTrade, len(events))
	for i, event := range events {
		if err := event.Validate(); err != nil {
			return err
		}
		trades[i] = event.MarketTrade()
	}
	if err := h.writer.InsertMarketTrades(ctx, trades); err != nil {
		return err
	}
	h.gate.Commit(events)
	return nil
}

type UserTradeHandler struct {
	writer UserTradeWriter
	gate   *EpochGate
}

func NewUserTradeHandler(writer UserTradeWriter) (*UserTradeHandler, error) {
	return NewUserTradeHandlerWithEpochGate(writer, nil)
}

// NewUserTradeHandlerWithEpochGate applies the same per-shard fencing check to
// user-trade projection before any MySQL write occurs.
func NewUserTradeHandlerWithEpochGate(writer UserTradeWriter, gate *EpochGate) (*UserTradeHandler, error) {
	if writer == nil {
		return nil, fmt.Errorf("trade: user trade writer is required")
	}
	return &UserTradeHandler{writer: writer, gate: gate}, nil
}

func (h *UserTradeHandler) HandleBatch(ctx context.Context, events []Event) error {
	if err := h.gate.Check(events); err != nil {
		return err
	}
	trades := make([]UserTrade, 0, len(events)*2)
	for _, event := range events {
		if err := event.Validate(); err != nil {
			return err
		}
		userTrades := event.UserTrades()
		trades = append(trades, userTrades[0], userTrades[1])
	}
	if err := h.writer.InsertUserTrades(ctx, trades); err != nil {
		return err
	}
	h.gate.Commit(events)
	return nil
}
