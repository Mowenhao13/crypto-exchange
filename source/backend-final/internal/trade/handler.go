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
}

func NewMarketTradeHandler(writer MarketTradeWriter) (*MarketTradeHandler, error) {
	if writer == nil {
		return nil, fmt.Errorf("trade: market trade writer is required")
	}
	return &MarketTradeHandler{writer: writer}, nil
}

func (h *MarketTradeHandler) HandleBatch(ctx context.Context, events []Event) error {
	trades := make([]MarketTrade, len(events))
	for i, event := range events {
		if err := event.Validate(); err != nil {
			return err
		}
		trades[i] = event.MarketTrade()
	}
	return h.writer.InsertMarketTrades(ctx, trades)
}

type UserTradeHandler struct {
	writer UserTradeWriter
}

func NewUserTradeHandler(writer UserTradeWriter) (*UserTradeHandler, error) {
	if writer == nil {
		return nil, fmt.Errorf("trade: user trade writer is required")
	}
	return &UserTradeHandler{writer: writer}, nil
}

func (h *UserTradeHandler) HandleBatch(ctx context.Context, events []Event) error {
	trades := make([]UserTrade, 0, len(events)*2)
	for _, event := range events {
		if err := event.Validate(); err != nil {
			return err
		}
		userTrades := event.UserTrades()
		trades = append(trades, userTrades[0], userTrades[1])
	}
	return h.writer.InsertUserTrades(ctx, trades)
}
