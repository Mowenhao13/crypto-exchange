package pipeline

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/matching"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/risk"
)

const (
	assetBTC  contract.AssetID = 1
	assetUSDT contract.AssetID = 2
)

func newTestExecutor() *Executor {
	rules := contract.MarketRules{
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: 1,
		PriceScale:   2,
		QtyScale:     2,
		QuoteScale:   2,
	}
	r := risk.NewCore(risk.Options{MaxMarkets: 1, InitialAccounts: 16, InitialReservations: 32})
	r.RegisterMarket(0, risk.MarketPair{
		BaseAsset:  assetBTC,
		QuoteAsset: assetUSDT,
		PriceScale: rules.PriceScale,
		QtyScale:   rules.QtyScale,
		QuoteScale: rules.QuoteScale,
	})
	m := matching.NewShardBooks(1)
	m.Register(0, matching.NewBook(matching.Options{
		MarketID:      1,
		MarketSlot:    0,
		Rules:         rules,
		OrderCapacity: 128,
	}))
	return NewExecutor(r, m)
}

func TestEndToEndFundsConservationAndPriceImprovement(t *testing.T) {
	exec := newTestExecutor()
	ws := contract.NewBatchWorkspace(16, 64)

	cmds := []contract.Command{
		// User 1 (seller) deposits 10.00 BTC (1000 lots)
		{Kind: contract.CommandCredit, UserID: 1, AssetID: assetBTC, Size: 1000, Timestamp: 1},
		// User 2 (buyer) deposits 500.00 USDT (50000 units)
		{Kind: contract.CommandCredit, UserID: 2, AssetID: assetUSDT, Size: 50000, Timestamp: 2},
		// Seller asks 4.00 BTC @ 100.00 (10000 ticks)
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 1, UserID: 1, Bid: false, Price: 10000, Size: 400, Timestamp: 3},
		// Buyer bids 4.00 BTC @ 120.00 (freezes 480.00 USDT, fills at 100.00 = 400.00 USDT -> 80.00 USDT refunded!)
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 2, UserID: 2, Bid: true, Price: 12000, Size: 400, Timestamp: 4},
	}

	exec.ExecuteBatch(cmds, ws)

	btcAvail, btcFrozen := exec.Risk().TotalAssets(assetBTC)
	usdtAvail, usdtFrozen := exec.Risk().TotalAssets(assetUSDT)
	if btcAvail != 1000 || btcFrozen != 0 {
		t.Fatalf("BTC conservation failed: avail=%d frozen=%d", btcAvail, btcFrozen)
	}
	if usdtAvail != 50000 || usdtFrozen != 0 {
		t.Fatalf("USDT conservation failed: avail=%d frozen=%d", usdtAvail, usdtFrozen)
	}
	if sellerQuote := exec.Risk().BalanceOf(1, assetUSDT); sellerQuote.Available != 40000 {
		t.Fatalf("seller USDT = %+v, want available=40000", sellerQuote)
	}
	if buyerQuote := exec.Risk().BalanceOf(2, assetUSDT); buyerQuote.Available != 10000 {
		t.Fatalf("buyer USDT = %+v, want available=10000 (price improvement refunded)", buyerQuote)
	}
	if buyerBTC := exec.Risk().BalanceOf(2, assetBTC); buyerBTC.Available != 400 {
		t.Fatalf("buyer BTC = %+v, want available=400", buyerBTC)
	}
	if exec.Risk().ActiveReservationCount() != 0 {
		t.Fatalf("expected 0 active reservations, got %d", exec.Risk().ActiveReservationCount())
	}
}

func TestEndToEndDeterministicReplay(t *testing.T) {
	run := func() ([]contract.Event, []contract.Event, risk.Balance, risk.Balance) {
		exec := newTestExecutor()
		ws := contract.NewBatchWorkspace(16, 64)
		cmds := []contract.Command{
			{Kind: contract.CommandCredit, UserID: 1, AssetID: assetBTC, Size: 500, Timestamp: 1},
			{Kind: contract.CommandCredit, UserID: 2, AssetID: assetUSDT, Size: 20000, Timestamp: 2},
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 1, UserID: 1, Bid: false, Price: 1000, Size: 200, Timestamp: 3},
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 2, UserID: 2, Bid: true, Price: 1000, Size: 150, Timestamp: 4},
			{Kind: contract.CommandCancel, MarketID: 1, MarketSlot: 0, OrderID: 1, UserID: 1, Timestamp: 5},
		}
		exec.ExecuteBatch(cmds, ws)
		mEv := append([]contract.Event(nil), ws.MatchEvents.Items...)
		aEv := append([]contract.Event(nil), ws.AccountEvents.Items...)
		return mEv, aEv, exec.Risk().BalanceOf(1, assetBTC), exec.Risk().BalanceOf(2, assetUSDT)
	}

	m1, a1, s1, b1 := run()
	m2, a2, s2, b2 := run()
	if len(m1) != len(m2) || len(a1) != len(a2) || s1 != s2 || b1 != b2 {
		t.Fatalf("replay divergence detected")
	}
	for i := range m1 {
		if m1[i] != m2[i] {
			t.Fatalf("match event[%d] mismatch", i)
		}
	}
	for i := range a1 {
		if a1[i] != a2[i] {
			t.Fatalf("account event[%d] mismatch", i)
		}
	}
}

func TestEndToEndZeroAllocSteadyState(t *testing.T) {
	exec := newTestExecutor()
	ws := contract.NewBatchWorkspace(8, 32)
	exec.Risk().Credit(1, assetBTC, 100_000_000, 1)
	exec.Risk().Credit(2, assetUSDT, 100_000_000, 1)

	oid := contract.OrderID(1)
	allocs := testing.AllocsPerRun(1000, func() {
		oid += 2
		cmds := [2]contract.Command{
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: oid, UserID: 1, Bid: false, Price: 1000, Size: 10, Timestamp: 2},
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: oid + 1, UserID: 2, Bid: true, Price: 1000, Size: 10, Timestamp: 3},
		}
		exec.ExecuteBatch(cmds[:], ws)
		ws.Reset()
	})
	if allocs != 0 {
		t.Fatalf("pipeline ExecuteBatch steady-state allocs = %v, want 0", allocs)
	}
}
