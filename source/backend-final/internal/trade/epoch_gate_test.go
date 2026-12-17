package trade

import (
	"context"
	"errors"
	"testing"
)

func TestEpochGateRejectsStaleEventBeforeWrite(t *testing.T) {
	writer := &memoryMarketTradeWriter{}
	gate := NewEpochGate()
	handler, err := NewMarketTradeHandlerWithEpochGate(writer, gate)
	if err != nil {
		t.Fatal(err)
	}

	current, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}
	current.Epoch = 7
	current.ShardID = "shard-0"
	if err := handler.HandleBatch(context.Background(), []Event{current}); err != nil {
		t.Fatalf("current epoch rejected: %v", err)
	}
	if len(writer.trades) != 1 {
		t.Fatalf("writer calls = %d, want 1", len(writer.trades))
	}

	stale := current
	stale.Epoch = 6
	stale.TradeID = 2
	if err := handler.HandleBatch(context.Background(), []Event{stale}); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("stale epoch error = %v, want ErrStaleEpoch", err)
	}
	if len(writer.trades) != 1 {
		t.Fatalf("stale event reached writer: calls=%d", len(writer.trades))
	}
}

func TestEpochGateAllowsLegacyZeroEpoch(t *testing.T) {
	event, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}
	event.Epoch = 0
	writer := &memoryMarketTradeWriter{}
	handler, err := NewMarketTradeHandlerWithEpochGate(writer, NewEpochGate())
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.HandleBatch(context.Background(), []Event{event}); err != nil {
		t.Fatalf("legacy zero epoch rejected: %v", err)
	}
}
