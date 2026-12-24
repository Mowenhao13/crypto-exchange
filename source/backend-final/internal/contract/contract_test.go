package contract

import "testing"

func TestSymbolRegistryRoundTrip(t *testing.T) {
	reg := NewSymbolRegistry()

	btcID, err := reg.RegisterMarket("BTC-USDT")
	if err != nil {
		t.Fatalf("RegisterMarket BTC-USDT: %v", err)
	}
	if btcID == 0 {
		t.Fatalf("expected non-zero MarketID")
	}
	sameID, err := reg.RegisterMarket("BTC-USDT")
	if err != nil || sameID != btcID {
		t.Fatalf("idempotent RegisterMarket mismatch: got (%d, %v), want (%d, nil)", sameID, err, btcID)
	}
	if got, ok := reg.MarketSymbol(btcID); !ok || got != "BTC-USDT" {
		t.Fatalf("MarketSymbol(%d) = (%q, %v), want (BTC-USDT, true)", btcID, got, ok)
	}
	if _, ok := reg.MarketSymbol(0); ok {
		t.Fatalf("expected MarketID 0 to be invalid")
	}

	usdtID, err := reg.RegisterAsset("USDT")
	if err != nil {
		t.Fatalf("RegisterAsset USDT: %v", err)
	}
	if got, ok := reg.AssetCode(usdtID); !ok || got != "USDT" {
		t.Fatalf("AssetCode(%d) = (%q, %v), want (USDT, true)", usdtID, got, ok)
	}
	if _, err := reg.RegisterAsset(""); err == nil {
		t.Fatalf("expected empty asset error")
	}
}

func TestMarketRulesValidation(t *testing.T) {
	rules := MarketRules{
		PriceTick:    100,
		BaseLotSize:  10,
		QuoteStep:    5,
		ScaleVersion: 2,
		PriceScale:   6,
		QtyScale:     4,
		QuoteScale:   6,
	}
	if got := rules.Validate(); got != RejectNone {
		t.Fatalf("Validate() = %v, want RejectNone", got)
	}
	if got := rules.ValidatePrice(0); got != RejectPriceNotPositive {
		t.Fatalf("ValidatePrice(0) = %v, want RejectPriceNotPositive", got)
	}
	if got := rules.ValidatePrice(150); got != RejectPriceTickMisaligned {
		t.Fatalf("ValidatePrice(150) = %v, want RejectPriceTickMisaligned", got)
	}
	if got := rules.ValidateBaseQuantity(15); got != RejectQtyLotMisaligned {
		t.Fatalf("ValidateBaseQuantity(15) = %v, want RejectQtyLotMisaligned", got)
	}
	if got := rules.ValidateQuoteQuantity(7); got != RejectQuoteStepMisaligned {
		t.Fatalf("ValidateQuoteQuantity(7) = %v, want RejectQuoteStepMisaligned", got)
	}
	if got := rules.ValidateScaleMetadata(6, 4, 6, 1); got != RejectScaleMismatch {
		t.Fatalf("ValidateScaleMetadata mismatch = %v, want RejectScaleMismatch", got)
	}
}

func TestBatchWorkspaceZeroAllocs(t *testing.T) {
	ws := NewBatchWorkspace(64, 256)
	ev := Event{
		Sequence: 1,
		MarketID: 1,
		Kind:     EventKindTrade,
	}
	allocs := testing.AllocsPerRun(1000, func() {
		ws.Prepare(32)
		for i := 0; i < 32; i++ {
			ws.PreRejects[i] = RejectNone
			ws.MatchEvents.Emit(ev)
			ws.Outcomes[i] = CommandOutcome{EventCount: 1, FinalStatus: OrderStatusFilled}
		}
		ws.Reset()
	})
	if allocs != 0 {
		t.Fatalf("BatchWorkspace cycle allocs = %v, want 0", allocs)
	}
}

func TestEventBufferResetCapped(t *testing.T) {
	buf := NewEventBuffer(4)
	for i := 0; i < 32; i++ {
		buf.Emit(Event{Sequence: uint64(i)})
	}
	if cap(buf.Items) <= 8 {
		t.Fatalf("expected buffer to grow beyond 8, got %d", cap(buf.Items))
	}
	buf.ResetCapped(8)
	if len(buf.Items) != 0 || cap(buf.Items) != 8 {
		t.Fatalf("ResetCapped(8) = (len=%d, cap=%d), want (0, 8)", len(buf.Items), cap(buf.Items))
	}
}

func TestRejectCodeMetadata(t *testing.T) {
	codes := []RejectCode{
		RejectNone,
		RejectUnknownMarket,
		RejectInsufficientBalance,
		RejectDuplicateOrderID,
		RejectOrderArenaExhausted,
		RejectPriceTickMisaligned,
	}
	for _, c := range codes {
		if c.String() == "" || c.HTTPStatus() == 0 {
			t.Fatalf("invalid metadata for RejectCode %d", c)
		}
		if c.IsRejected() != (c != RejectNone) {
			t.Fatalf("IsRejected mismatch for %v", c)
		}
	}
}
