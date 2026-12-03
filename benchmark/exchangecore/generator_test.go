package exchangecore

import (
	"reflect"
	"testing"
)

func TestGeneratorIsDeterministic(t *testing.T) {
	plan := DataPlan{
		Name:                   "generator-test",
		Symbols:                8,
		Users:                  64,
		Accounts:               128,
		PrefillOrders:          300,
		BenchmarkCommands:      1000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 40,
	}
	config := DefaultGeneratorConfig(plan, 23)
	first, err := GenerateWorkload(config)
	if err != nil {
		t.Fatal(err)
	}
	second, err := GenerateWorkload(config)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("generator is not deterministic")
	}
	if len(first.Fill) != plan.PrefillOrders {
		t.Fatalf("fill commands = %d", len(first.Fill))
	}
	if len(first.Benchmark) != plan.BenchmarkCommands {
		t.Fatalf("benchmark commands = %d", len(first.Benchmark))
	}
}

func TestGeneratorBuildsValidOrderLifecycle(t *testing.T) {
	plan := SingleSpotPlan()
	plan.PrefillOrders = 200
	plan.BenchmarkCommands = 2000
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 7))
	if err != nil {
		t.Fatal(err)
	}
	if workload.Stats.Move == 0 || workload.Stats.Cancel == 0 {
		t.Fatalf("unexpected command mix: %+v", workload.Stats)
	}
}
