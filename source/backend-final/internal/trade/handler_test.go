package trade

import (
	"context"
	"testing"
)

type memoryMarketTradeWriter struct {
	trades []MarketTrade
}

func (w *memoryMarketTradeWriter) InsertMarketTrades(_ context.Context, trades []MarketTrade) error {
	w.trades = append(w.trades, trades...)
	return nil
}

type memoryUserTradeWriter struct {
	trades []UserTrade
}

func (w *memoryUserTradeWriter) InsertUserTrades(_ context.Context, trades []UserTrade) error {
	w.trades = append(w.trades, trades...)
	return nil
}

func TestHandlersMapAndExpandEvents(t *testing.T) {
	event, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}

	marketWriter := &memoryMarketTradeWriter{}
	marketHandler, err := NewMarketTradeHandler(marketWriter)
	if err != nil {
		t.Fatal(err)
	}
	if err := marketHandler.HandleBatch(context.Background(), []Event{event}); err != nil {
		t.Fatal(err)
	}
	if len(marketWriter.trades) != 1 || marketWriter.trades[0].TradeID != event.TradeID {
		t.Fatalf("unexpected market trades: %+v", marketWriter.trades)
	}

	userWriter := &memoryUserTradeWriter{}
	userHandler, err := NewUserTradeHandler(userWriter)
	if err != nil {
		t.Fatal(err)
	}
	if err := userHandler.HandleBatch(context.Background(), []Event{event}); err != nil {
		t.Fatal(err)
	}
	if len(userWriter.trades) != 2 {
		t.Fatalf("user trades = %d, want 2", len(userWriter.trades))
	}
	if userWriter.trades[0].Role != RoleMaker || userWriter.trades[1].Role != RoleTaker {
		t.Fatalf("unexpected roles: %+v", userWriter.trades)
	}
}
