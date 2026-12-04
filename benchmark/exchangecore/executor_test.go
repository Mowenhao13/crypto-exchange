package exchangecore

import (
	"context"
	"runtime"
	"testing"
)

func TestEngineExecutesGeneratedWorkloadDeterministically(t *testing.T) {
	plan := DataPlan{
		Name:                   "executor-test",
		Symbols:                4,
		Users:                  32,
		Accounts:               64,
		PrefillOrders:          200,
		BenchmarkCommands:      1000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 50,
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 23))
	if err != nil {
		t.Fatal(err)
	}

	run := func() uint64 {
		engine, err := NewEngine(plan, EngineOptions{
			MatchingEngines:           2,
			RingBufferSize:            4096,
			OrderPoolCapacityBySymbol: recommendedOrderPoolCapacities(workload),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer engine.Close()
		if _, err := engine.ExecuteBatch(context.Background(), workload.Fill); err != nil {
			t.Fatal(err)
		}
		hash, err := engine.ExecuteBatch(context.Background(), workload.Benchmark)
		if err != nil {
			t.Fatal(err)
		}
		return hash
	}

	first := run()
	second := run()
	if first != second {
		t.Fatalf("state hash first=%d second=%d", first, second)
	}
}

func TestDefaultJournalEncodeShardsRespectsSchedulerBudget(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(previous)
	})

	for _, test := range []struct {
		workers int
		want    int
	}{
		{workers: 0, want: 4},
		{workers: 1, want: 4},
		{workers: 2, want: 2},
		{workers: 4, want: 1},
		{workers: 8, want: 1},
	} {
		if got := defaultJournalEncodeShards(test.workers); got != test.want {
			t.Fatalf("workers=%d encode shards=%d, want %d", test.workers, got, test.want)
		}
	}
}
