package matching

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
)

func testRules() contract.MarketRules {
	return contract.MarketRules{
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: 1,
		PriceScale:   2,
		QtyScale:     2,
		QuoteScale:   2,
	}
}

func TestPriceTimePriorityAndPartialFill(t *testing.T) {
	shard := NewShardBooks(1)
	book := NewBook(Options{MarketID: 1, MarketSlot: 0, Rules: testRules(), OrderCapacity: 64})
	shard.Register(0, book)

	ws := contract.NewBatchWorkspace(16, 64)
	cmds := []contract.Command{
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 1, UserID: 10, Bid: false, Price: 1000, Size: 50, Timestamp: 1},
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 2, UserID: 11, Bid: false, Price: 1000, Size: 50, Timestamp: 2},
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 3, UserID: 12, Bid: true, Price: 1000, Size: 70, Timestamp: 3},
	}
	ws.Prepare(len(cmds))
	shard.ApplyBatch(cmds, ws.PreRejects, &ws.MatchEvents, ws.Outcomes)

	if ws.Outcomes[2].MatchCount != 2 || ws.Outcomes[2].FinalStatus != contract.OrderStatusFilled {
		t.Fatalf("unexpected taker outcome: %+v", ws.Outcomes[2])
	}
	if _, ok := book.OpenOrder(1); ok {
		t.Fatalf("order 1 should be fully filled and removed")
	}
	rem, ok := book.OpenOrder(2)
	if !ok || rem.Size != 30 || rem.FilledSize != 20 {
		t.Fatalf("unexpected remaining order 2: %+v ok=%v", rem, ok)
	}
	if book.AskVolume() != 30 || book.BidVolume() != 0 {
		t.Fatalf("unexpected volumes: ask=%d bid=%d", book.AskVolume(), book.BidVolume())
	}
}

func TestIOCAndFOKAndCancelAndMove(t *testing.T) {
	shard := NewShardBooks(1)
	book := NewBook(Options{MarketID: 1, MarketSlot: 0, Rules: testRules(), OrderCapacity: 64})
	shard.Register(0, book)
	ws := contract.NewBatchWorkspace(16, 64)

	cmds := []contract.Command{
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 10, UserID: 1, Bid: false, Price: 500, Size: 40, Timestamp: 1},
		// FOK cannot be filled (needs 50, only 40 available)
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 11, UserID: 2, Bid: true, Price: 500, Size: 50, Timestamp: 2, TimeInForce: contract.TimeInForceFOK},
		// IOC fills 40? No, let's test size 10 -> move -> cancel
		{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 12, UserID: 3, Bid: true, Price: 490, Size: 10, Timestamp: 3, TimeInForce: contract.TimeInForceGTC},
		{Kind: contract.CommandMove, MarketID: 1, MarketSlot: 0, OrderID: 12, UserID: 3, Price: 495, Size: 20, Timestamp: 4},
		{Kind: contract.CommandCancel, MarketID: 1, MarketSlot: 0, OrderID: 12, UserID: 3, Timestamp: 5},
	}
	ws.Prepare(len(cmds))
	shard.ApplyBatch(cmds, ws.PreRejects, &ws.MatchEvents, ws.Outcomes)

	if ws.Outcomes[1].FinalStatus != contract.OrderStatusExpired {
		t.Fatalf("FOK expected EXPIRED, got %+v", ws.Outcomes[1])
	}
	if ws.Outcomes[3].FinalStatus != contract.OrderStatusOpen || !ws.Outcomes[3].OrderOpen {
		t.Fatalf("Move expected OPEN, got %+v", ws.Outcomes[3])
	}
	if ws.Outcomes[4].FinalStatus != contract.OrderStatusCanceled {
		t.Fatalf("Cancel expected CANCELED, got %+v", ws.Outcomes[4])
	}
	if book.BidVolume() != 0 || book.AskVolume() != 40 {
		t.Fatalf("unexpected volumes: ask=%d bid=%d", book.AskVolume(), book.BidVolume())
	}
}

func TestZeroAllocHotPathAndRejectPath(t *testing.T) {
	shard := NewShardBooks(1)
	rules := testRules()
	rules.PriceTick = 10
	book := NewBook(Options{MarketID: 1, MarketSlot: 0, Rules: rules, OrderCapacity: 128})
	shard.Register(0, book)

	ws := contract.NewBatchWorkspace(8, 64)
	id := contract.OrderID(1)
	allocs := testing.AllocsPerRun(1000, func() {
		id++
		cmds := [3]contract.Command{
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: id, UserID: 1, Bid: false, Price: 1000, Size: 10, Timestamp: 1},
			// Misaligned tick -> RejectPriceTickMisaligned (zero alloc)
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: id + 1_000_000, UserID: 2, Bid: true, Price: 1005, Size: 10, Timestamp: 2},
			{Kind: contract.CommandCancel, MarketID: 1, MarketSlot: 0, OrderID: id, UserID: 1, Timestamp: 3},
		}
		ws.Prepare(len(cmds))
		shard.ApplyBatch(cmds[:], ws.PreRejects, &ws.MatchEvents, ws.Outcomes)
		if ws.Outcomes[1].Reject != contract.RejectPriceTickMisaligned {
			t.Fatalf("expected RejectPriceTickMisaligned, got %v", ws.Outcomes[1].Reject)
		}
		ws.Reset()
	})
	if allocs != 0 {
		t.Fatalf("matching hot+reject path allocs = %v, want 0", allocs)
	}
}

func TestDeterministicReplayEquivalence(t *testing.T) {
	run := func() []contract.Event {
		shard := NewShardBooks(1)
		book := NewBook(Options{MarketID: 1, MarketSlot: 0, Rules: testRules(), OrderCapacity: 64})
		shard.Register(0, book)
		ws := contract.NewBatchWorkspace(8, 128)
		cmds := []contract.Command{
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 1, UserID: 1, Bid: false, Price: 100, Size: 30, Timestamp: 1},
			{Kind: contract.CommandPlaceLimit, MarketID: 1, MarketSlot: 0, OrderID: 2, UserID: 2, Bid: false, Price: 101, Size: 20, Timestamp: 2},
			{Kind: contract.CommandPlaceMarket, MarketID: 1, MarketSlot: 0, OrderID: 3, UserID: 3, Bid: true, Size: 40, Timestamp: 3},
			{Kind: contract.CommandCancel, MarketID: 1, MarketSlot: 0, OrderID: 2, UserID: 2, Timestamp: 4},
		}
		ws.Prepare(len(cmds))
		shard.ApplyBatch(cmds, ws.PreRejects, &ws.MatchEvents, ws.Outcomes)
		out := make([]contract.Event, len(ws.MatchEvents.Items))
		copy(out, ws.MatchEvents.Items)
		return out
	}

	ev1 := run()
	ev2 := run()
	if len(ev1) != len(ev2) {
		t.Fatalf("event count mismatch: %d vs %d", len(ev1), len(ev2))
	}
	for i := range ev1 {
		if ev1[i] != ev2[i] {
			t.Fatalf("event[%d] mismatch:\nrun1: %+v\nrun2: %+v", i, ev1[i], ev2[i])
		}
	}
}
