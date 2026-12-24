package risk

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
)

const (
	assetBTC  contract.AssetID = 1
	assetUSDT contract.AssetID = 2
)

func setupCore() *Core {
	c := NewCore(Options{MaxMarkets: 2, InitialAccounts: 16, InitialReservations: 16})
	c.RegisterMarket(0, MarketPair{
		BaseAsset:  assetBTC,
		QuoteAsset: assetUSDT,
		PriceScale: 2,
		QtyScale:   2,
		QuoteScale: 2,
	})
	return c
}

func TestPrepareAndInsufficientBalance(t *testing.T) {
	c := setupCore()
	ws := contract.NewBatchWorkspace(8, 32)
	cmds := []contract.Command{
		{Kind: contract.CommandCredit, UserID: 1, AssetID: assetUSDT, Size: 1000, Timestamp: 1},
		{Kind: contract.CommandPlaceLimit, MarketSlot: 0, OrderID: 1, UserID: 1, Bid: true, Price: 100, Size: 600, Timestamp: 2},
		// Needs 500, only 400 available -> RejectInsufficientBalance
		{Kind: contract.CommandPlaceLimit, MarketSlot: 0, OrderID: 2, UserID: 1, Bid: true, Price: 100, Size: 500, Timestamp: 3},
	}
	ws.Prepare(len(cmds))
	c.PrepareBatch(cmds, ws.PreRejects, &ws.AccountEvents)

	if ws.PreRejects[2] != contract.RejectInsufficientBalance {
		t.Fatalf("expected RejectInsufficientBalance, got %v", ws.PreRejects[2])
	}
	bal := c.BalanceOf(1, assetUSDT)
	if bal.Available != 400 || bal.Frozen != 600 {
		t.Fatalf("unexpected balance: %+v", bal)
	}
	if c.ActiveReservationCount() != 1 {
		t.Fatalf("expected 1 active reservation, got %d", c.ActiveReservationCount())
	}
}

func TestZeroAllocPrepareAndRelease(t *testing.T) {
	c := setupCore()
	if rej := c.Credit(1, assetUSDT, 10_000_000, 1); rej != contract.RejectNone {
		t.Fatal(rej)
	}
	ws := contract.NewBatchWorkspace(4, 16)
	orderID := contract.OrderID(1)
	allocs := testing.AllocsPerRun(1000, func() {
		orderID++
		cmds := [1]contract.Command{
			{Kind: contract.CommandPlaceLimit, MarketSlot: 0, OrderID: orderID, UserID: 1, Bid: true, Price: 100, Size: 100, Timestamp: 2},
		}
		ws.Prepare(1)
		c.PrepareBatch(cmds[:], ws.PreRejects, &ws.AccountEvents)
		// Force matching reject so FinalizeBatch releases the reservation slot back to freelist.
		ws.Outcomes[0] = contract.CommandOutcome{Reject: contract.RejectPriceTickMisaligned}
		c.FinalizeBatch(cmds[:], ws.MatchEvents.Items, ws.Outcomes, &ws.AccountEvents)
		ws.Reset()
	})
	if allocs != 0 {
		t.Fatalf("risk prepare+release allocs = %v, want 0", allocs)
	}
	if c.ActiveReservationCount() != 0 {
		t.Fatalf("expected 0 active reservations, got %d", c.ActiveReservationCount())
	}
}
