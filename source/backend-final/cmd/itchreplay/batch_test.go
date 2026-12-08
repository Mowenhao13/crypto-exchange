package main

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
)

func TestBatchPlannerMaintainsITCHLifecycleOrder(t *testing.T) {
	worker, err := newReplayWorker(0, config{
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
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
