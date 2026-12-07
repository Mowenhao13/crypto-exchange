package exchangecore

import "testing"

func TestScenarioMatrixMatchesExchangeCore(t *testing.T) {
	scenarios := Scenarios()
	if got, want := len(scenarios), 44; got != want {
		t.Fatalf("scenario count = %d, want %d", got, want)
	}

	ids := make(map[string]bool, len(scenarios))
	for _, scenario := range scenarios {
		if ids[scenario.ID] {
			t.Fatalf("duplicate scenario id %q", scenario.ID)
		}
		ids[scenario.ID] = true
		if err := ValidateScenario(scenario); err != nil {
			t.Fatalf("%s: %v", scenario.ID, err)
		}
	}
	for _, id := range []string{
		"throughput_margin",
		"throughput_exchange",
		"throughput_peak",
		"throughput_multi_symbol_medium",
		"throughput_multi_symbol_large",
		"throughput_multi_symbol_huge",
		"latency_margin",
		"latency_multi_symbol_huge",
		"latency_commands_margin",
		"avalanche_multi_symbol_large",
		"hiccup_margin",
		"persistence_multi_symbol_huge",
		"journaling_multi_symbol_huge",
		"latency_journaling_multi_symbol_huge",
		"throughput_journaling_multi_symbol_huge",
		"orderbook_direct_1m",
	} {
		if !ids[id] {
			t.Fatalf("missing scenario %q", id)
		}
	}
}

func TestStandardDataPlans(t *testing.T) {
	tests := []struct {
		name     string
		plan     DataPlan
		symbols  int
		accounts int
		prefill  int
		commands int
	}{
		{"single", SingleSpotPlan(), 1, 2000, 1000, 3_000_000},
		{"medium", MediumPlan(), 10_000, 3_300_000, 1_000_000, 3_000_000},
		{"large", LargePlan(), 50_000, 10_000_000, 3_000_000, 3_000_000},
		{"huge", HugePlan(), 100_000, 33_000_000, 30_000_000, 10_000_000},
	}
	for _, test := range tests {
		if test.plan.Symbols != test.symbols ||
			test.plan.Accounts != test.accounts ||
			test.plan.PrefillOrders != test.prefill ||
			test.plan.BenchmarkCommands != test.commands {
			t.Fatalf("%s plan = %+v", test.name, test.plan)
		}
	}
}

func TestSmokeScalePreservesScenarioShape(t *testing.T) {
	scenario, ok := FindScenario("throughput_multi_symbol_huge")
	if !ok {
		t.Fatal("huge scenario not found")
	}
	smoke := scenario.WithScale(ScaleSmoke)
	if smoke.Plan.Symbols < 1 || smoke.Plan.Symbols > 200 {
		t.Fatalf("smoke symbols = %d", smoke.Plan.Symbols)
	}
	if smoke.Plan.BenchmarkCommands > 20_000 {
		t.Fatalf("smoke commands = %d", smoke.Plan.BenchmarkCommands)
	}
	if smoke.Iterations > 3 {
		t.Fatalf("smoke iterations = %d", smoke.Iterations)
	}
	if smoke.Plan.Name != scenario.Plan.Name {
		t.Fatalf("smoke plan name changed: %s", smoke.Plan.Name)
	}
}

func TestPerformancePresets(t *testing.T) {
	latency := LatencyPerformanceConfig()
	if latency.RingBufferSize != 2048 ||
		latency.WaitStrategy != WaitBusySpin ||
		latency.JournalWriteMode != "async" ||
		latency.JournalPipelineDepth != 4 ||
		latency.JournalBurstGroupSize != 4096 {
		t.Fatalf("latency preset = %+v", latency)
	}
	throughput := ThroughputPerformanceConfig()
	if throughput.RingBufferSize != 64*1024 ||
		throughput.MatchingEngines != 4 ||
		throughput.RiskEngines != 2 ||
		throughput.MessagesInGroupLimit != 4096 {
		t.Fatalf("throughput preset = %+v", throughput)
	}
}

func TestLatencyScenarioSchedulingPolicies(t *testing.T) {
	for _, test := range []struct {
		id         string
		yieldEvery int
		idleSpin   int
	}{
		{"latency_journaling_margin", 0, 1_024},
		{"latency_journaling_exchange", 0, 1_024},
		{"latency_journaling_multi_symbol_medium", 8, 0},
		{"latency_margin", 0, 1_024},
		{"latency_multi_symbol_medium", 8, 0},
		{"hiccup_margin", 0, 1_024},
	} {
		scenario, ok := FindScenario(test.id)
		if !ok {
			t.Fatalf("scenario %q not found", test.id)
		}
		if got := scenario.Performance.LatencyPacingYieldEvery; got != test.yieldEvery {
			t.Fatalf(
				"scenario %s yield every=%d, want %d",
				test.id,
				got,
				test.yieldEvery,
			)
		}
		if got := scenario.Performance.WorkerIdleSpinLimit; got != test.idleSpin {
			t.Fatalf(
				"scenario %s idle spin=%d, want %d",
				test.id,
				got,
				test.idleSpin,
			)
		}
	}
}
