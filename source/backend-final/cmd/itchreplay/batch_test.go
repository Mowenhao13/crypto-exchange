package main

import (
	"errors"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
)

func TestRetryableOverloadClassification(t *testing.T) {
	for _, err := range []error{
		errReplayOverload,
		errors.New("account durable: projection overloaded"),
		errors.New("sequencer: overloaded: in-flight limit reached"),
		errors.New("sequencer: overloaded: ingress queue full"),
	} {
		if !isRetryableOverload(err) {
			t.Fatalf("not classified as retryable: %v", err)
		}
	}
	if isRetryableOverload(errors.New("permission denied")) {
		t.Fatal("permission error was classified as retryable")
	}
}

func TestCleanupRetryClassification(t *testing.T) {
	for _, err := range []error{
		errReplayOverload,
		errors.New("ingest: connection reset by peer"),
		errors.New("ingest: i/o timeout"),
	} {
		if !isRetryableCleanupError(err) {
			t.Fatalf("cleanup error was not retryable: %v", err)
		}
	}
	if isRetryableCleanupError(errors.New("permission denied")) {
		t.Fatal("permission error was classified as retryable cleanup error")
	}
}

func TestReplayErrorClassUsesBoundedCategories(t *testing.T) {
	if got := replayErrorClass(errors.New("account durable: projection overloaded")); got != "projection_overloaded" {
		t.Fatalf("projection class=%q", got)
	}
	if got := replayErrorClass(errors.New("ingest: remote append failed: gateway: order not found")); got != "order_not_found" {
		t.Fatalf("order class=%q", got)
	}
	if got := replayErrorClass(errors.New("ingest: remote append failed: order 123 not found")); got != "order_not_found" {
		t.Fatalf("numeric order class=%q", got)
	}
}

func TestBatchPlannerMaintainsITCHLifecycleOrder(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	planner := newBatchPlanner(worker)
	planner.planAdd(itchreplay.Message{
		Type:        itchreplay.MessageAddNoMPID,
		StockLocate: 1,
		Stock:       "AAPL",
		OrderRef:    42,
		Side:        'B',
		Shares:      10,
		Price:       1_000_000,
	})
	planner.planExecute(itchreplay.Message{
		Type:     itchreplay.MessageExecute,
		Stock:    "AAPL",
		OrderRef: 42,
		Shares:   2,
	})
	planner.planCancel(itchreplay.Message{
		Type:     itchreplay.MessageCancel,
		Stock:    "AAPL",
		OrderRef: 42,
		Shares:   2,
	})

	wantKinds := []command.Kind{
		command.KindPlaceLimit,
		command.KindPlaceLimit,
		command.KindCancel,
		command.KindPlaceLimit,
	}
	if len(planner.commands) != len(wantKinds) {
		t.Fatalf("commands=%d want=%d: %+v", len(planner.commands), len(wantKinds), planner.commands)
	}
	for i, want := range wantKinds {
		if planner.commands[i].Kind != want {
			t.Fatalf("command %d kind=%s want=%s", i, planner.commands[i].Kind, want)
		}
		if planner.commands[i].Market != "AAPL-USDT" {
			t.Fatalf("command %d market=%s", i, planner.commands[i].Market)
		}
	}
	if planner.commands[0].TimeInForce != engine.TimeInForceGTC ||
		planner.commands[1].TimeInForce != engine.TimeInForceIOC ||
		planner.commands[3].TimeInForce != engine.TimeInForceGTC {
		t.Fatalf("unexpected time-in-force order: %+v", planner.commands)
	}
	if order, ok := planner.lookup(42); !ok || order.remaining != 6 {
		t.Fatalf("planned order=%+v ok=%v want remaining=6", order, ok)
	}
}

func TestBatchPlannerEvictsWithinHotMarketBeforeColdMarket(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"COLD-USDT", "HOT-USDT"},
		marketByStock:           map[string]string{"COLD": "COLD-USDT", "HOT": "HOT-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          100,
		maxOutstandingPerWorker: 100,
		maxOutstandingPerMarket: 2,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	planner := newBatchPlanner(worker)
	planner.planAdd(itchreplay.Message{
		Type: itchreplay.MessageAddNoMPID, StockLocate: 0, Stock: "COLD",
		OrderRef: 1, Side: 'B', Shares: 10, Price: 1_000_000,
	})
	for ref := uint64(2); ref <= 4; ref++ {
		planner.planAdd(itchreplay.Message{
			Type: itchreplay.MessageAddNoMPID, StockLocate: 1, Stock: "HOT",
			OrderRef: ref, Side: 'B', Shares: 10, Price: 1_000_000,
		})
	}
	if _, ok := planner.lookup(1); !ok {
		t.Fatal("cold market order was evicted")
	}
	if planner.marketLive("HOT-USDT") != 2 {
		t.Fatalf("hot market live=%d want=2", planner.marketLive("HOT-USDT"))
	}
	if len(planner.actions) != 5 {
		t.Fatalf("actions=%d want=5", len(planner.actions))
	}
	eviction := planner.actions[3]
	if eviction.kind != batchActionEvict ||
		eviction.order.market != "HOT-USDT" ||
		eviction.ref != 2 {
		t.Fatalf("unexpected eviction action: %+v", eviction)
	}
}

func TestBatchPlannerEnforcesGlobalOutstandingCap(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"HOT-USDT"},
		marketByStock:           map[string]string{"HOT": "HOT-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          2,
		maxOutstandingPerWorker: 100,
		maxOutstandingPerMarket: 100,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	planner := newBatchPlanner(worker)
	for ref := uint64(1); ref <= 3; ref++ {
		planner.planAdd(itchreplay.Message{
			Type:        itchreplay.MessageAddNoMPID,
			StockLocate: 1,
			Stock:       "HOT",
			OrderRef:    ref,
			Side:        'B',
			Shares:      10,
			Price:       1_000_000,
		})
	}
	if planner.live != 2 {
		t.Fatalf("planned live=%d want=2", planner.live)
	}
	if _, ok := planner.lookup(1); ok {
		t.Fatal("oldest order was not evicted")
	}
	if _, ok := planner.lookup(3); !ok {
		t.Fatal("new order was rejected")
	}
}

func TestBatchPlannerBoundsGlobalEvictionCommands(t *testing.T) {
	state := newRunState()
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"HOT-USDT"},
		marketByStock:           map[string]string{"HOT": "HOT-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        4,
		maxInflightCommands:     4_096,
		maxOutstanding:          10,
		maxOutstandingPerWorker: 100,
		maxOutstandingPerMarket: 100,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	for ref := uint64(1); ref <= 20; ref++ {
		worker.addOrder(ref, liveOrder{
			exchangeID: engine.OrderID(ref),
			userID:     7,
			market:     "HOT-USDT",
			price:      1_000_000,
			remaining:  10,
			bid:        true,
			stock:      "HOT",
		})
	}
	planner := newBatchPlanner(worker)
	planner.planAdd(itchreplay.Message{
		Type:        itchreplay.MessageAddNoMPID,
		StockLocate: 1,
		Stock:       "HOT",
		OrderRef:    99,
		Side:        'B',
		Shares:      10,
		Price:       1_000_000,
	})
	if len(planner.commands) > worker.cfg.maxBatchCommands-2 {
		t.Fatalf("eviction commands=%d exceeds bound", len(planner.commands))
	}
	if _, ok := planner.lookup(99); ok {
		t.Fatal("new order bypassed bounded eviction limit")
	}
}

func TestBatchPlannerResetClearsReusableOverlay(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	worker.addOrder(1, liveOrder{
		exchangeID: engine.OrderID(1),
		userID:     7,
		market:     "AAPL-USDT",
		price:      1_000_000,
		remaining:  10,
		bid:        true,
		stock:      "AAPL",
	})
	planner := newBatchPlanner(worker)
	planner.planAdd(itchreplay.Message{
		Type:        itchreplay.MessageAddNoMPID,
		StockLocate: 1,
		Stock:       "AAPL",
		OrderRef:    2,
		Side:        'B',
		Shares:      10,
		Price:       1_000_000,
	})
	if len(planner.commands) == 0 || len(planner.actions) == 0 {
		t.Fatal("planner did not record pending state")
	}

	planner.reset()
	if len(planner.overlay) != 0 ||
		len(planner.marketDelta) != 0 ||
		len(planner.commands) != 0 ||
		len(planner.actions) != 0 {
		t.Fatalf("planner retained stale state after reset: %+v", planner)
	}
	if planner.live != len(worker.orders) {
		t.Fatalf("planned live=%d want=%d", planner.live, len(worker.orders))
	}
	if _, ok := planner.lookup(2); ok {
		t.Fatal("pending order leaked into reset planner")
	}
	if _, ok := planner.lookup(1); !ok {
		t.Fatal("worker order disappeared after planner reset")
	}
}

func TestCompactLiveRefsDropsDeadReferences(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	worker.liveRefs = make([]uint64, 4_097)
	for i := range worker.liveRefs {
		worker.liveRefs[i] = uint64(i + 1)
	}
	worker.compactLiveRefs()
	if len(worker.liveRefs) != 0 {
		t.Fatalf("liveRefs=%d want=0", len(worker.liveRefs))
	}
}

func TestBatchPlannerEvictionQueueIsFIFOPerMarket(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for ref := uint64(1); ref <= 2; ref++ {
		worker.addOrder(ref, liveOrder{
			exchangeID: engine.OrderID(ref),
			userID:     7,
			market:     "AAPL-USDT",
			price:      1_000_000,
			remaining:  10,
			bid:        true,
			stock:      "AAPL",
		})
	}
	planner := newBatchPlanner(worker)
	if !planner.planEviction("AAPL-USDT") {
		t.Fatal("first market eviction failed")
	}
	if got := planner.actions[0].ref; got != 1 {
		t.Fatalf("first eviction ref=%d want=1", got)
	}
	if !planner.planEviction("AAPL-USDT") {
		t.Fatal("second market eviction failed")
	}
	if got := planner.actions[1].ref; got != 2 {
		t.Fatalf("second eviction ref=%d want=2", got)
	}
	if planner.planEviction("AAPL-USDT") {
		t.Fatal("eviction queue returned an exhausted market")
	}
}

func TestBatchPlannerReinsertedOrderMovesToFIFOTail(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for ref := uint64(1); ref <= 2; ref++ {
		worker.addOrder(ref, liveOrder{
			exchangeID: engine.OrderID(ref),
			userID:     7,
			market:     "AAPL-USDT",
			price:      1_000_000,
			remaining:  10,
			bid:        true,
			stock:      "AAPL",
		})
	}
	planner := newBatchPlanner(worker)
	order, _ := worker.orders[1]
	planner.remove(1)
	planner.set(1, order)
	if !planner.planEviction("AAPL-USDT") {
		t.Fatal("market eviction failed")
	}
	if got := planner.actions[0].ref; got != 2 {
		t.Fatalf("reinserted ref evicted before older ref: got=%d want=2", got)
	}
}

func TestGlobalLiveOrderLeasePreventsOvershootAndOverEviction(t *testing.T) {
	state := newRunState()
	cfg := config{
		markets:                 []string{"AAPL-USDT", "MSFT-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT", "MSFT": "MSFT-USDT"},
		userIDs:                 []int64{7},
		workers:                 2,
		queueDepth:              64,
		batchSize:               64,
		maxBatchCommands:        256,
		maxInflightCommands:     4_096,
		maxOutstanding:          10,
		maxOutstandingPerWorker: 10,
		maxOutstandingPerMarket: 10,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
	}
	w0, err := newReplayWorker(0, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	w1, err := newReplayWorker(1, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}

	p0 := newBatchPlanner(w0)
	p1 := newBatchPlanner(w1)
	for i := 1; i <= 8; i++ {
		p0.planAdd(itchreplay.Message{
			Type:        itchreplay.MessageAddNoMPID,
			StockLocate: 1,
			Stock:       "AAPL",
			OrderRef:    uint64(i),
			Side:        'B',
			Shares:      10,
			Price:       1_000_000,
		})
	}
	for i := 101; i <= 108; i++ {
		p1.planAdd(itchreplay.Message{
			Type:        itchreplay.MessageAddNoMPID,
			StockLocate: 2,
			Stock:       "MSFT",
			OrderRef:    uint64(i),
			Side:        'B',
			Shares:      10,
			Price:       1_000_000,
		})
	}

	if total := p0.live + p1.live; total != 10 {
		t.Fatalf("total planned live orders=%d want=10 (p0=%d, p1=%d)", total, p0.live, p1.live)
	}
	if planned := state.plannedLive.Load(); planned != 10 {
		t.Fatalf("plannedLive=%d want=10", planned)
	}

	// Simulate w0 deleting 4 orders and syncing its lease so w1 can use them.
	for i := 1; i <= 4; i++ {
		w0.addOrder(uint64(i), liveOrder{market: "AAPL-USDT"})
	}
	w0.syncGlobalLease()
	if got := state.plannedLive.Load(); got != 6 {
		t.Fatalf("plannedLive after shrink=%d want=6", got)
	}
	if !w1.ensureGlobalRoom(p1.live + 4) {
		t.Fatal("expected w1 to claim released global room")
	}
}
