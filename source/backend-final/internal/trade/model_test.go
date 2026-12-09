package trade

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestFromEngineMapsAggressorBid(t *testing.T) {
	event, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}

	if event.TradeID != 9001 || event.Symbol != "ETHUSDT" {
		t.Fatalf("unexpected identity: %+v", event)
	}
	if event.MakerOrderID != 11 || event.TakerOrderID != 12 {
		t.Fatalf("unexpected maker/taker: %+v", event)
	}
	if event.MakerUserID != 1 || event.TakerUserID != 2 {
		t.Fatalf("unexpected users: %+v", event)
	}
	if event.AggressorSide != SideBuy {
		t.Fatalf("aggressor side = %s", event.AggressorSide)
	}
	if event.Price != "100.25000000" ||
		event.Qty != "2.00000000" ||
		event.QuoteQty != "200.500000" {
		t.Fatalf("unexpected amounts: %+v", event)
	}
	if event.CreatedAt != 1_764_637_323_123_000 {
		t.Fatalf("created_at = %d", event.CreatedAt)
	}

	userTrades := event.UserTrades()
	if userTrades[0].UserID != 1 || userTrades[0].Side != SideSell || userTrades[0].Role != RoleMaker {
		t.Fatalf("unexpected maker fill: %+v", userTrades[0])
	}
	if userTrades[1].UserID != 2 || userTrades[1].Side != SideBuy || userTrades[1].Role != RoleTaker {
		t.Fatalf("unexpected taker fill: %+v", userTrades[1])
	}
	for _, fill := range userTrades {
		if fill.FeeUnits != "0" || fill.FeeAsset != "" {
			t.Fatalf("unexpected zero-fee fields: %+v", fill)
		}
	}
}

func TestCanonicalSymbolAllowsDigits(t *testing.T) {
	symbol, err := canonicalSymbol("PBR_A_8148-USDT")
	if err != nil {
		t.Fatal(err)
	}
	if symbol != "PBRA8148USDT" {
		t.Fatalf("symbol=%q", symbol)
	}
}

func TestFromEngineMapsAggressorAsk(t *testing.T) {
	engineEvent := testEngineTrade(false)
	engineEvent.Trade.BidOrder = engineEvent.Trade.AskOrder
	engineEvent.Trade.AskOrder = engine.OrderSnapshot{
		ID:     12,
		UserID: 2,
		Price:  10_025_000_000,
		Bid:    false,
		Status: engine.OrderStatusFilled,
	}

	event, err := FromEngine(engineEvent)
	if err != nil {
		t.Fatal(err)
	}
	if event.AggressorSide != SideSell ||
		event.MakerOrderID != 11 ||
		event.TakerOrderID != 12 {
		t.Fatalf("unexpected mapping: %+v", event)
	}

	userTrades := event.UserTrades()
	if userTrades[0].Side != SideBuy || userTrades[1].Side != SideSell {
		t.Fatalf("unexpected user sides: %+v", userTrades)
	}
}

func TestFromEngineNormalizesNanosecondTimestampAndTinyQuantity(t *testing.T) {
	engineEvent := testEngineTrade(true)
	engineEvent.Trade.Timestamp = 1_764_637_323_123_456_789
	engineEvent.Trade.Size = 1
	engineEvent.Trade.QuoteUnits = 1

	event, err := FromEngine(engineEvent)
	if err != nil {
		t.Fatal(err)
	}
	if event.CreatedAt != 1_764_637_323_123_456 {
		t.Fatalf("created_at = %d", event.CreatedAt)
	}
	if event.Qty != "0.00000001" {
		t.Fatalf("qty = %q", event.Qty)
	}
}

func TestEventJSONRoundTrip(t *testing.T) {
	want, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}

	var got Event
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("round trip got %+v, want %+v", got, want)
	}
}

func TestEventValidation(t *testing.T) {
	valid, err := FromEngine(testEngineTrade(true))
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		event Event
	}{
		{name: "zero trade id", event: func() Event { value := valid; value.TradeID = 0; return value }()},
		{name: "zero user", event: func() Event { value := valid; value.MakerUserID = 0; return value }()},
		{name: "bad side", event: func() Event { value := valid; value.AggressorSide = "UNKNOWN"; return value }()},
		{name: "bad price", event: func() Event { value := valid; value.PriceTicks = "NaN"; return value }()},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if err := test.event.Validate(); !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("validation error = %v", err)
			}
		})
	}
}

func testEngineTrade(aggressorBid bool) engine.Event {
	return engine.Event{
		Sequence:     7,
		Market:       "ETH-USDT",
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: 9001,
			AskOrder: engine.OrderSnapshot{
				ID:           11,
				UserID:       1,
				Price:        10_025_000_000,
				OriginalSize: 200_000_000,
				FilledSize:   200_000_000,
				Timestamp:    1_765_000_000_000,
				Status:       engine.OrderStatusFilled,
				Bid:          false,
				Type:         engine.OrderTypeLimit,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceGTC,
			},
			BidOrder: engine.OrderSnapshot{
				ID:           12,
				UserID:       2,
				Price:        10_025_000_000,
				OriginalSize: 200_000_000,
				FilledSize:   200_000_000,
				Timestamp:    1_765_000_000_001,
				Status:       engine.OrderStatusFilled,
				Bid:          true,
				Type:         engine.OrderTypeMarket,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceIOC,
			},
			Size:         200_000_000,
			Price:        10_025_000_000,
			QuoteUnits:   200_500_000,
			AggressorBid: aggressorBid,
			Timestamp:    time.Date(2025, 12, 2, 1, 2, 3, 123_000_000, time.UTC).UnixMilli(),
		},
	}
}
