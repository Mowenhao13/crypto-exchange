package exchangecore

import (
	"fmt"
	"strings"
	"time"
)

type Family string

const (
	FamilyThroughput           Family = "throughput"
	FamilyLatency              Family = "latency"
	FamilyCommandLatency       Family = "command-latency"
	FamilyAvalanche            Family = "avalanche"
	FamilyHiccup               Family = "hiccup"
	FamilyPersistence          Family = "persistence"
	FamilyJournaling           Family = "journaling"
	FamilyLatencyJournaling    Family = "latency-journaling"
	FamilyThroughputJournaling Family = "throughput-journaling"
	FamilyOrderBookThroughput  Family = "orderbook-throughput"
)

type Scale string

const (
	ScaleSmoke Scale = "smoke"
	ScaleFull  Scale = "full"
)

type SymbolMode string

const (
	SymbolSpot   SymbolMode = "spot"
	SymbolMargin SymbolMode = "margin"
	SymbolMixed  SymbolMode = "mixed"
)

type PreFillMode string

const (
	PreFillOrders            PreFillMode = "orders-number"
	PreFillOrdersPlusQuarter PreFillMode = "orders-number-plus-quarter"
)

type WaitStrategy string

const (
	WaitBlocking WaitStrategy = "blocking"
	WaitBusySpin WaitStrategy = "busy-spin"
)

// PerformanceConfig mirrors exchange-core's execution presets using the
// concepts available in the Go implementation.
type PerformanceConfig struct {
	Name                    string        `json:"name"`
	RingBufferSize          int           `json:"ring_buffer_size"`
	MatchingEngines         int           `json:"matching_engines"`
	RiskEngines             int           `json:"risk_engines"`
	MessagesInGroupLimit    int           `json:"messages_in_group_limit"`
	MaxGroupDuration        time.Duration `json:"max_group_duration"`
	SendL2ForEveryCommand   bool          `json:"send_l2_for_every_command"`
	L2RefreshDepth          int           `json:"l2_refresh_depth"`
	WaitStrategy            WaitStrategy  `json:"wait_strategy"`
	OrderBookImplementation string        `json:"order_book_implementation"`
	JournalWriteMode        string        `json:"journal_write_mode,omitempty"`
	JournalPipelineDepth    int           `json:"journal_pipeline_depth,omitempty"`
	JournalBurstGroupSize   int           `json:"journal_burst_group_size,omitempty"`
	LatencyPacingYieldEvery int           `json:"latency_pacing_yield_every,omitempty"`
	WorkerIdleSpinLimit     int           `json:"worker_idle_spin_limit,omitempty"`
}

func BasePerformanceConfig() PerformanceConfig {
	return PerformanceConfig{
		Name:                    "base",
		RingBufferSize:          16 * 1024,
		MatchingEngines:         1,
		RiskEngines:             1,
		MessagesInGroupLimit:    256,
		MaxGroupDuration:        10 * time.Microsecond,
		L2RefreshDepth:          8,
		WaitStrategy:            WaitBlocking,
		OrderBookImplementation: "naive",
		JournalWriteMode:        "async",
		JournalPipelineDepth:    4,
		JournalBurstGroupSize:   4096,
	}
}

func LatencyPerformanceConfig() PerformanceConfig {
	cfg := BasePerformanceConfig()
	cfg.Name = "latency"
	cfg.RingBufferSize = 2 * 1024
	cfg.WaitStrategy = WaitBusySpin
	cfg.OrderBookImplementation = "direct"
	return cfg
}

func applyLatencyScheduling(perf *PerformanceConfig, workers int) {
	if workers > 1 {
		perf.LatencyPacingYieldEvery = 8
		perf.WorkerIdleSpinLimit = 0
		return
	}
	perf.LatencyPacingYieldEvery = 0
	perf.WorkerIdleSpinLimit = 1_024
}

func ThroughputPerformanceConfig() PerformanceConfig {
	cfg := BasePerformanceConfig()
	cfg.Name = "throughput"
	cfg.RingBufferSize = 64 * 1024
	cfg.MatchingEngines = 4
	cfg.RiskEngines = 2
	cfg.MessagesInGroupLimit = 4096
	cfg.MaxGroupDuration = 4 * time.Millisecond
	cfg.WaitStrategy = WaitBusySpin
	cfg.OrderBookImplementation = "direct"
	return cfg
}

// DataPlan is the normalized exchange-core workload matrix. Accounts and Users
// are retained for reporting and deterministic ID generation. The Go matching
// core does not currently contain a separate balance/risk engine.
type DataPlan struct {
	Name                   string      `json:"name"`
	Symbols                int         `json:"symbols"`
	Users                  int         `json:"users"`
	Accounts               int         `json:"accounts"`
	PrefillOrders          int         `json:"prefill_orders"`
	BenchmarkCommands      int         `json:"benchmark_commands"`
	SymbolMode             SymbolMode  `json:"symbol_mode"`
	PreFillMode            PreFillMode `json:"prefill_mode"`
	AvalancheIOC           bool        `json:"avalanche_ioc"`
	Journaling             bool        `json:"journaling"`
	Snapshot               bool        `json:"snapshot"`
	ExpectedOrderBookDepth int         `json:"expected_orderbook_depth"`
}

func (p DataPlan) EffectivePrefillOrders() int {
	if p.PreFillMode == PreFillOrdersPlusQuarter {
		return p.PrefillOrders * 5 / 4
	}
	return p.PrefillOrders
}

func SingleSpotPlan() DataPlan {
	return DataPlan{
		Name:                   "single-spot",
		Symbols:                1,
		Users:                  1000,
		Accounts:               2000,
		PrefillOrders:          1000,
		BenchmarkCommands:      3_000_000,
		SymbolMode:             SymbolSpot,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 1000,
	}
}

func SingleMarginPlan() DataPlan {
	plan := SingleSpotPlan()
	plan.Name = "single-margin"
	plan.SymbolMode = SymbolMargin
	return plan
}

func PeakPlan() DataPlan {
	return DataPlan{
		Name:                   "peak",
		Symbols:                100,
		Users:                  5000,
		Accounts:               10_000,
		PrefillOrders:          10_000,
		BenchmarkCommands:      3_000_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 100,
	}
}

func MediumPlan() DataPlan {
	return DataPlan{
		Name:                   "medium",
		Symbols:                10_000,
		Users:                  1_000_000,
		Accounts:               3_300_000,
		PrefillOrders:          1_000_000,
		BenchmarkCommands:      3_000_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 100,
	}
}

func LargePlan() DataPlan {
	return DataPlan{
		Name:                   "large",
		Symbols:                50_000,
		Users:                  3_000_000,
		Accounts:               10_000_000,
		PrefillOrders:          3_000_000,
		BenchmarkCommands:      3_000_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 60,
	}
}

func HugePlan() DataPlan {
	return DataPlan{
		Name:                   "huge",
		Symbols:                100_000,
		Users:                  10_000_000,
		Accounts:               33_000_000,
		PrefillOrders:          30_000_000,
		BenchmarkCommands:      10_000_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 300,
	}
}

func JournalingSmallPlan() DataPlan {
	return DataPlan{
		Name:                   "journaling-small",
		Symbols:                1000,
		Users:                  50_000,
		Accounts:               100_000,
		PrefillOrders:          50_000,
		BenchmarkCommands:      3_000_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrdersPlusQuarter,
		ExpectedOrderBookDepth: 50,
	}
}

func OrderBookPlan(name string, commands, depth int) DataPlan {
	plan := SingleSpotPlan()
	plan.Name = name
	plan.PrefillOrders = depth
	plan.BenchmarkCommands = commands
	plan.ExpectedOrderBookDepth = depth
	return plan
}

type Scenario struct {
	ID                string            `json:"id"`
	Family            Family            `json:"family"`
	Description       string            `json:"description"`
	Plan              DataPlan          `json:"plan"`
	Performance       PerformanceConfig `json:"performance"`
	Iterations        int               `json:"iterations"`
	WarmupCycles      int               `json:"warmup_cycles"`
	CommandIterations int               `json:"command_iterations"`
	LatencyStartRate  int               `json:"latency_start_rate"`
	LatencyRateStep   int               `json:"latency_rate_step"`
	LatencyWarmupRate int               `json:"latency_warmup_rate"`
	MaxLatencyRates   int               `json:"max_latency_rates"`
	HiccupRate        int               `json:"hiccup_rate"`
	HiccupThreshold   time.Duration     `json:"hiccup_threshold"`
	HiccupCycles      int               `json:"hiccup_cycles"`
}

func (s Scenario) WithScale(scale Scale) Scenario {
	if scale == "" || scale == ScaleFull {
		return s
	}
	if scale != ScaleSmoke {
		panic(fmt.Sprintf("unknown benchmark scale %q", scale))
	}

	s.Plan = smokePlan(s.Plan)
	s.Iterations = minPositive(s.Iterations, 3)
	s.WarmupCycles = minPositive(s.WarmupCycles, 1)
	s.CommandIterations = minPositive(s.CommandIterations, 2)
	s.LatencyStartRate = minPositive(s.LatencyStartRate, 20_000)
	s.LatencyRateStep = minPositive(s.LatencyRateStep, 20_000)
	s.LatencyWarmupRate = minPositive(s.LatencyWarmupRate, 50_000)
	s.MaxLatencyRates = minPositive(s.MaxLatencyRates, 3)
	s.HiccupCycles = minPositive(s.HiccupCycles, 1)
	return s
}

func smokePlan(plan DataPlan) DataPlan {
	plan.BenchmarkCommands = minPositive(plan.BenchmarkCommands, 20_000)
	plan.PrefillOrders = minPositive(plan.PrefillOrders, 5_000)
	plan.Symbols = minPositive(plan.Symbols, 200)
	plan.Users = minPositive(plan.Users, 2_000)
	plan.Accounts = minPositive(plan.Accounts, 5_000)
	if plan.Accounts < plan.Users {
		plan.Accounts = plan.Users
	}
	if plan.Symbols == 0 {
		plan.Symbols = 1
	}
	return plan
}

func minPositive(value, cap int) int {
	if value <= 0 || value > cap {
		return cap
	}
	return value
}

func Scenarios() []Scenario {
	var scenarios []Scenario

	throughputSingle := func(id string, plan DataPlan, description string) Scenario {
		perf := ThroughputPerformanceConfig()
		perf.Name = "throughput-single"
		perf.RingBufferSize = 16 * 1024
		perf.MatchingEngines = 1
		perf.RiskEngines = 1
		perf.MessagesInGroupLimit = 4096
		return Scenario{
			ID:          id,
			Family:      FamilyThroughput,
			Description: description,
			Plan:        plan,
			Performance: perf,
			Iterations:  50,
		}
	}

	scenarios = append(scenarios,
		throughputSingle("throughput_margin", SingleMarginPlan(), "single-symbol futures margin throughput"),
		throughputSingle("throughput_exchange", SingleSpotPlan(), "single-symbol spot throughput"),
	)

	peakPerf := ThroughputPerformanceConfig()
	peakPerf.Name = "throughput-peak"
	peakPerf.RingBufferSize = 16 * 1024
	peakPerf.MessagesInGroupLimit = 1536
	scenarios = append(scenarios, Scenario{
		ID:          "throughput_peak",
		Family:      FamilyThroughput,
		Description: "100-symbol peak throughput",
		Plan:        PeakPlan(),
		Performance: peakPerf,
		Iterations:  50,
	})

	for _, item := range []struct {
		id          string
		plan        DataPlan
		description string
	}{
		{"throughput_multi_symbol_medium", MediumPlan(), "10K-symbol mixed medium throughput"},
		{"throughput_multi_symbol_large", LargePlan(), "50K-symbol mixed large throughput"},
		{"throughput_multi_symbol_huge", HugePlan(), "100K-symbol mixed huge throughput"},
	} {
		scenarios = append(scenarios, Scenario{
			ID:          item.id,
			Family:      FamilyThroughput,
			Description: item.description,
			Plan:        item.plan,
			Performance: ThroughputPerformanceConfig(),
			Iterations:  25,
		})
	}

	latencySingle := func(id string, plan DataPlan, description string, warmup int) Scenario {
		perf := LatencyPerformanceConfig()
		perf.Name = "latency-single"
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		return Scenario{
			ID:                id,
			Family:            FamilyLatency,
			Description:       description,
			Plan:              plan,
			Performance:       perf,
			WarmupCycles:      warmup,
			LatencyStartRate:  200_000,
			LatencyRateStep:   100_000,
			LatencyWarmupRate: 1_000_000,
			MaxLatencyRates:   10_000,
		}
	}
	scenarios = append(scenarios,
		latencySingle("latency_margin", SingleMarginPlan(), "single-symbol futures margin offered-rate latency", 16),
		latencySingle("latency_exchange", SingleSpotPlan(), "single-symbol spot offered-rate latency", 16),
	)
	for _, item := range []struct {
		id     string
		plan   DataPlan
		ring   int
		warmup int
	}{
		{"latency_multi_symbol_medium", MediumPlan(), 32 * 1024, 8},
		{"latency_multi_symbol_large", LargePlan(), 32 * 1024, 4},
		{"latency_multi_symbol_huge", HugePlan(), 64 * 1024, 2},
	} {
		perf := LatencyPerformanceConfig()
		perf.Name = "latency-multi-symbol"
		perf.RingBufferSize = item.ring
		perf.MatchingEngines = 4
		perf.RiskEngines = 2
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		scenarios = append(scenarios, Scenario{
			ID:                item.id,
			Family:            FamilyLatency,
			Description:       item.plan.Name + " offered-rate latency",
			Plan:              item.plan,
			Performance:       perf,
			WarmupCycles:      item.warmup,
			LatencyStartRate:  200_000,
			LatencyRateStep:   100_000,
			LatencyWarmupRate: 1_000_000,
			MaxLatencyRates:   10_000,
		})
	}

	commandSingle := func(id string, plan DataPlan, description string) Scenario {
		perf := LatencyPerformanceConfig()
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		return Scenario{
			ID:                id,
			Family:            FamilyCommandLatency,
			Description:       description,
			Plan:              plan,
			Performance:       perf,
			CommandIterations: 32,
		}
	}
	scenarios = append(scenarios,
		commandSingle("latency_commands_margin", SingleMarginPlan(), "one-command-in-flight margin latency"),
		commandSingle("latency_commands_exchange", SingleSpotPlan(), "one-command-in-flight spot latency"),
	)
	for _, item := range []struct {
		id   string
		plan DataPlan
	}{
		{"latency_commands_multi_symbol_medium", MediumPlan()},
		{"latency_commands_multi_symbol_large", LargePlan()},
		{"latency_commands_multi_symbol_huge", HugePlan()},
	} {
		perf := LatencyPerformanceConfig()
		perf.RingBufferSize = 64 * 1024
		perf.MatchingEngines = 4
		perf.RiskEngines = 2
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		scenarios = append(scenarios, Scenario{
			ID:                item.id,
			Family:            FamilyCommandLatency,
			Description:       item.plan.Name + " one-command-in-flight latency",
			Plan:              item.plan,
			Performance:       perf,
			CommandIterations: 32,
		})
	}

	avalancheSingle := func(id string, plan DataPlan, description string) Scenario {
		perf := LatencyPerformanceConfig()
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		return Scenario{
			ID:                id,
			Family:            FamilyAvalanche,
			Description:       description,
			Plan:              plan,
			Performance:       perf,
			CommandIterations: 32,
		}
	}
	marginAvalanche := SingleMarginPlan()
	marginAvalanche.AvalancheIOC = true
	exchangeAvalanche := SingleSpotPlan()
	exchangeAvalanche.AvalancheIOC = true
	scenarios = append(scenarios,
		avalancheSingle("avalanche_margin", marginAvalanche, "single-symbol margin avalanche IOC"),
		avalancheSingle("avalanche_exchange", exchangeAvalanche, "single-symbol spot avalanche IOC"),
	)
	mediumAvalanche := MediumPlan()
	mediumAvalanche.Symbols = 2000
	mediumAvalanche.AvalancheIOC = true
	largeAvalanche := LargePlan()
	largeAvalanche.Symbols = 5000
	largeAvalanche.AvalancheIOC = true
	for _, item := range []struct {
		id   string
		plan DataPlan
	}{
		{"avalanche_multi_symbol_medium", mediumAvalanche},
		{"avalanche_multi_symbol_large", largeAvalanche},
	} {
		perf := LatencyPerformanceConfig()
		perf.RingBufferSize = 64 * 1024
		perf.MatchingEngines = 1
		perf.RiskEngines = 4
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		scenarios = append(scenarios, Scenario{
			ID:                item.id,
			Family:            FamilyAvalanche,
			Description:       item.plan.Name + " avalanche IOC",
			Plan:              item.plan,
			Performance:       perf,
			CommandIterations: 32,
		})
	}

	hiccupPerf := LatencyPerformanceConfig()
	applyLatencyScheduling(&hiccupPerf, hiccupPerf.MatchingEngines)
	scenarios = append(scenarios, Scenario{
		ID:              "hiccup_margin",
		Family:          FamilyHiccup,
		Description:     "single-symbol margin runtime hiccups",
		Plan:            SingleMarginPlan(),
		Performance:     hiccupPerf,
		HiccupRate:      500_000,
		HiccupThreshold: 200 * time.Microsecond,
		HiccupCycles:    10_000,
		WarmupCycles:    3,
	})

	persistenceSingle := func(id string, plan DataPlan) Scenario {
		perf := ThroughputPerformanceConfig()
		perf.RingBufferSize = 32 * 1024
		perf.MatchingEngines = 1
		perf.RiskEngines = 1
		perf.MessagesInGroupLimit = 512
		plan.PreFillMode = PreFillOrdersPlusQuarter
		plan.Snapshot = true
		return Scenario{
			ID:          id,
			Family:      FamilyPersistence,
			Description: plan.Name + " snapshot persistence",
			Plan:        plan,
			Performance: perf,
			Iterations:  10,
		}
	}
	scenarios = append(scenarios,
		persistenceSingle("persistence_margin", SingleMarginPlan()),
		persistenceSingle("persistence_exchange", SingleSpotPlan()),
	)
	for _, item := range []struct {
		id   string
		plan DataPlan
		risk int
	}{
		{"persistence_multi_symbol_medium", MediumPlan(), 2},
		{"persistence_multi_symbol_large", LargePlan(), 4},
		{"persistence_multi_symbol_huge", HugePlan(), 4},
	} {
		perf := ThroughputPerformanceConfig()
		perf.RingBufferSize = 32 * 1024
		perf.MatchingEngines = 4
		perf.RiskEngines = item.risk
		perf.MessagesInGroupLimit = 1024
		item.plan.PreFillMode = PreFillOrdersPlusQuarter
		item.plan.Snapshot = true
		scenarios = append(scenarios, Scenario{
			ID:          item.id,
			Family:      FamilyPersistence,
			Description: item.plan.Name + " snapshot persistence",
			Plan:        item.plan,
			Performance: perf,
			Iterations:  25,
		})
	}

	journalingSingle := func(id string, plan DataPlan) Scenario {
		perf := ThroughputPerformanceConfig()
		perf.MatchingEngines = 1
		perf.RiskEngines = 1
		plan.PreFillMode = PreFillOrdersPlusQuarter
		plan.Journaling = true
		return Scenario{
			ID:          id,
			Family:      FamilyJournaling,
			Description: plan.Name + " snapshot plus journal recovery",
			Plan:        plan,
			Performance: perf,
			Iterations:  10,
		}
	}
	scenarios = append(scenarios,
		journalingSingle("journaling_margin", SingleMarginPlan()),
		journalingSingle("journaling_exchange", SingleSpotPlan()),
	)
	for _, item := range []struct {
		id     string
		plan   DataPlan
		me, re int
		ring   int
		group  int
		iters  int
	}{
		{"journaling_multi_symbol_small", JournalingSmallPlan(), 2, 2, 64 * 1024, 4096, 25},
		{"journaling_multi_symbol_medium", MediumPlan(), 4, 2, 64 * 1024, 4096, 25},
		{"journaling_multi_symbol_large", LargePlan(), 4, 4, 64 * 1024, 4096, 25},
		{"journaling_multi_symbol_huge", HugePlan(), 4, 4, 128 * 1024, 1024, 10},
	} {
		perf := ThroughputPerformanceConfig()
		perf.RingBufferSize = item.ring
		perf.MatchingEngines = item.me
		perf.RiskEngines = item.re
		perf.MessagesInGroupLimit = item.group
		item.plan.PreFillMode = PreFillOrdersPlusQuarter
		item.plan.Journaling = true
		scenarios = append(scenarios, Scenario{
			ID:          item.id,
			Family:      FamilyJournaling,
			Description: item.plan.Name + " snapshot plus journal recovery",
			Plan:        item.plan,
			Performance: perf,
			Iterations:  item.iters,
		})
	}

	latencyJournalingSingle := func(id string, plan DataPlan, warmup int) Scenario {
		perf := LatencyPerformanceConfig()
		perf.RingBufferSize = 32 * 1024
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		plan.Journaling = true
		return Scenario{
			ID:                id,
			Family:            FamilyLatencyJournaling,
			Description:       plan.Name + " offered-rate latency with disk journaling",
			Plan:              plan,
			Performance:       perf,
			WarmupCycles:      warmup,
			LatencyStartRate:  200_000,
			LatencyRateStep:   100_000,
			LatencyWarmupRate: 1_000_000,
			MaxLatencyRates:   10_000,
		}
	}
	scenarios = append(scenarios,
		latencyJournalingSingle("latency_journaling_margin", SingleMarginPlan(), 6),
		latencyJournalingSingle("latency_journaling_exchange", SingleSpotPlan(), 6),
	)
	for _, item := range []struct {
		id     string
		plan   DataPlan
		ring   int
		warmup int
	}{
		{"latency_journaling_multi_symbol_medium", MediumPlan(), 32 * 1024, 3},
		{"latency_journaling_multi_symbol_large", LargePlan(), 32 * 1024, 3},
		{"latency_journaling_multi_symbol_huge", HugePlan(), 64 * 1024, 2},
	} {
		perf := LatencyPerformanceConfig()
		perf.RingBufferSize = item.ring
		perf.MatchingEngines = 4
		perf.RiskEngines = 2
		applyLatencyScheduling(&perf, perf.MatchingEngines)
		item.plan.Journaling = true
		scenarios = append(scenarios, Scenario{
			ID:                item.id,
			Family:            FamilyLatencyJournaling,
			Description:       item.plan.Name + " journaled offered-rate latency",
			Plan:              item.plan,
			Performance:       perf,
			WarmupCycles:      item.warmup,
			LatencyStartRate:  200_000,
			LatencyRateStep:   100_000,
			LatencyWarmupRate: 1_000_000,
			MaxLatencyRates:   10_000,
		})
	}

	throughputJournalingSingle := func(id string, plan DataPlan) Scenario {
		perf := ThroughputPerformanceConfig()
		perf.RingBufferSize = 32 * 1024
		perf.MatchingEngines = 1
		perf.RiskEngines = 1
		perf.MessagesInGroupLimit = 1536
		plan.Journaling = true
		return Scenario{
			ID:          id,
			Family:      FamilyThroughputJournaling,
			Description: plan.Name + " throughput with disk journaling",
			Plan:        plan,
			Performance: perf,
			Iterations:  50,
		}
	}
	scenarios = append(scenarios,
		throughputJournalingSingle("throughput_journaling_margin", SingleMarginPlan()),
		throughputJournalingSingle("throughput_journaling_exchange", SingleSpotPlan()),
	)
	for _, item := range []struct {
		id   string
		plan DataPlan
	}{
		{"throughput_journaling_multi_symbol_medium", MediumPlan()},
		{"throughput_journaling_multi_symbol_large", LargePlan()},
		{"throughput_journaling_multi_symbol_huge", HugePlan()},
	} {
		item.plan.Journaling = true
		scenarios = append(scenarios, Scenario{
			ID:          item.id,
			Family:      FamilyThroughputJournaling,
			Description: item.plan.Name + " journaled throughput",
			Plan:        item.plan,
			Performance: ThroughputPerformanceConfig(),
			Iterations:  25,
		})
	}

	for _, item := range []struct {
		id   string
		plan DataPlan
	}{
		{"orderbook_direct_1k", OrderBookPlan("orderbook-1k", 3_000_000, 1000)},
		{"orderbook_direct_1m", OrderBookPlan("orderbook-1m", 5_000_000, 1_000_000)},
	} {
		perf := LatencyPerformanceConfig()
		perf.Name = "orderbook-direct"
		perf.MatchingEngines = 1
		perf.RiskEngines = 0
		scenarios = append(scenarios, Scenario{
			ID:          item.id,
			Family:      FamilyOrderBookThroughput,
			Description: item.plan.Name + " direct orderbook throughput",
			Plan:        item.plan,
			Performance: perf,
			Iterations:  32,
		})
	}

	return scenarios
}

func FindScenario(id string) (Scenario, bool) {
	id = strings.TrimSpace(id)
	for _, scenario := range Scenarios() {
		if scenario.ID == id {
			return scenario, true
		}
	}
	return Scenario{}, false
}

func FilterScenarios(family Family) []Scenario {
	all := Scenarios()
	if family == "" || family == "all" {
		return all
	}
	filtered := make([]Scenario, 0, len(all))
	for _, scenario := range all {
		if scenario.Family == family {
			filtered = append(filtered, scenario)
		}
	}
	return filtered
}

func ValidateScenario(scenario Scenario) error {
	if scenario.ID == "" {
		return fmt.Errorf("scenario id is required")
	}
	if scenario.Plan.Symbols < 1 {
		return fmt.Errorf("%s: symbols must be positive", scenario.ID)
	}
	if scenario.Plan.Users < 1 {
		return fmt.Errorf("%s: users must be positive", scenario.ID)
	}
	if scenario.Plan.BenchmarkCommands < 1 {
		return fmt.Errorf("%s: benchmark commands must be positive", scenario.ID)
	}
	if scenario.Performance.MatchingEngines < 1 {
		return fmt.Errorf("%s: matching engines must be positive", scenario.ID)
	}
	if scenario.Performance.RingBufferSize < 1 {
		return fmt.Errorf("%s: ring buffer size must be positive", scenario.ID)
	}
	return nil
}
