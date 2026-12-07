package exchangecore

import (
	"context"
	"testing"
)

func TestRunScheduledCycleUsesTrackedCompletionsAndShardedHistograms(t *testing.T) {
	plan := DataPlan{
		Name:                   "scheduled-cycle-test",
		Symbols:                4,
		Users:                  32,
		Accounts:               64,
		PrefillOrders:          200,
		BenchmarkCommands:      1_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 50,
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 23))
	if err != nil {
		t.Fatal(err)
	}
	scenario := Scenario{
		ID:           "scheduled-cycle-test",
		Family:       FamilyLatency,
		Plan:         plan,
		WarmupCycles: 0,
		Performance:  LatencyPerformanceConfig(),
	}
	scenario.Performance.MatchingEngines = 4
	scenario.Performance.RingBufferSize = 1_024

	rate, err := runScheduledCycle(
		context.Background(),
		scenario,
		workload,
		100_000,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if rate.CommandErrors != 0 {
		t.Fatalf("command errors = %d, want 0", rate.CommandErrors)
	}
	if got, want := rate.Histogram.Count, uint64(len(workload.Benchmark)); got != want {
		t.Fatalf("histogram count = %d, want %d", got, want)
	}
	if rate.StateHash == 0 {
		t.Fatal("state hash is zero")
	}
}

func TestShouldYieldLatencyPacing(t *testing.T) {
	for _, test := range []struct {
		interval int
		index    int
		want     bool
	}{
		{interval: 0, index: 8, want: false},
		{interval: 8, index: 0, want: false},
		{interval: 8, index: 8, want: true},
		{interval: 8, index: 9, want: false},
	} {
		if got := shouldYieldLatencyPacing(test.interval, test.index); got != test.want {
			t.Fatalf(
				"interval=%d index=%d got=%v want=%v",
				test.interval,
				test.index,
				got,
				test.want,
			)
		}
	}
}
