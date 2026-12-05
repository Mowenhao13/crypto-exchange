package exchangecore

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestCommandMetricIndex(t *testing.T) {
	tests := []struct {
		name    string
		command Command
		want    uint8
	}{
		{"move", Command{Kind: CommandMove}, commandMetricMove},
		{"gtc", Command{Kind: CommandPlace, OrderType: BenchmarkGTC}, commandMetricPlaceGTC},
		{"cancel", Command{Kind: CommandCancel}, commandMetricCancel},
		{"ioc", Command{Kind: CommandPlace, OrderType: BenchmarkIOC}, commandMetricPlaceIOC},
		{"reduce", Command{Kind: CommandReduce}, commandMetricReduce},
		{"fok", Command{Kind: CommandPlace, OrderType: BenchmarkFOKBudget}, commandMetricPlaceFOKBudget},
		{"unknown", Command{Kind: CommandPlace}, commandMetricUnknown},
	}
	for _, test := range tests {
		if got := commandMetricIndex(test.command); got != test.want {
			t.Fatalf("%s operation index = %d, want %d", test.name, got, test.want)
		}
	}
}

func TestFixedHistogramMatchesHistogram(t *testing.T) {
	values := []int64{
		1_500,
		2_000,
		3_000,
		4_000,
		5_000,
		10_000,
		100_000,
		1_000_000,
	}
	var fixed fixedHistogram
	reference := NewHistogram()
	for _, value := range values {
		fixed.recordNanos(value)
		reference.RecordNanos(value)
	}
	got := fixed.snapshot()
	want := reference.Snapshot()
	if got != want {
		t.Fatalf("fixed histogram = %+v, want %+v", got, want)
	}
}

func TestCommandOperationMetricsSnapshot(t *testing.T) {
	commands := make([]Command, 128)
	for i := range commands {
		commands[i] = Command{Kind: CommandMove, Seq: uint64(i + 1)}
	}
	commands[64] = Command{Kind: CommandPlace, OrderType: BenchmarkGTC, Seq: 65}
	metrics := newCommandOperationMetrics(commands, 1)
	for i := range commands {
		metrics.recordCompletion(int64(i + 1))
	}

	report := metrics.snapshot(500_000)
	if len(report) != 2 {
		t.Fatalf("operation report size = %d, want 2", len(report))
	}
	move := report["move"]
	if move.Count != 127 || move.Latency.Count != 1 {
		t.Fatalf("move report = %+v", move)
	}
	if move.Frequency != 127.0/128.0 || math.Abs(move.OfferedRatePerSec-500_000*127.0/128.0) > 1e-6 {
		t.Fatalf("move frequency = %f, offered rate = %f", move.Frequency, move.OfferedRatePerSec)
	}
	if gtc := report["place_GTC"]; gtc.Count != 1 || gtc.Latency.Count != 1 {
		t.Fatalf("GTC report = %+v", gtc)
	}
	var frequencySum float64
	for _, operation := range report {
		frequencySum += operation.Frequency
	}
	if math.Abs(frequencySum-1) > 1e-12 {
		t.Fatalf("frequency sum = %f, want 1", frequencySum)
	}
}

func TestCommandOperationMetricsMultipleCycles(t *testing.T) {
	commands := make([]Command, 128)
	for i := range commands {
		commands[i] = Command{Kind: CommandMove, Seq: uint64(i + 1)}
	}
	metrics := newCommandOperationMetrics(commands, 2)
	for i := 0; i < len(commands)*2; i++ {
		metrics.recordCompletion(int64(i + 1))
	}

	move := metrics.snapshot(500_000)["move"]
	if move.Count != 256 {
		t.Fatalf("move count = %d, want 256", move.Count)
	}
	if move.Latency.Count != 4 {
		t.Fatalf("move latency samples = %d, want 4", move.Latency.Count)
	}
}

func TestRunHiccupReportsByOperation(t *testing.T) {
	scenario, ok := FindScenario("hiccup_margin")
	if !ok {
		t.Fatal("hiccup_margin scenario not found")
	}
	if scenario.Performance.MatchingEngines != 1 {
		t.Fatalf("hiccup_margin matching engines = %d, want 1", scenario.Performance.MatchingEngines)
	}
	scenario.Plan.PrefillOrders = 200
	scenario.Plan.BenchmarkCommands = 2_000
	scenario.HiccupRate = 200_000
	scenario.HiccupThreshold = time.Millisecond
	scenario.HiccupCycles = 1
	scenario.WarmupCycles = 0

	result, err := Run(context.Background(), scenario, RunOptions{
		Scale: ScaleFull,
		Seed:  23,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Hiccups == nil {
		t.Fatal("hiccup report is nil")
	}
	if len(result.Hiccups.ByOperation) == 0 {
		t.Fatal("operation report is empty")
	}
	if result.Hiccups.LatencySampleStride != commandOperationLatencySampleStride {
		t.Fatalf(
			"latency sample stride = %d, want %d",
			result.Hiccups.LatencySampleStride,
			commandOperationLatencySampleStride,
		)
	}

	var count uint64
	var frequencySum float64
	var offeredRateSum float64
	for operation, metrics := range result.Hiccups.ByOperation {
		if metrics.Count == 0 || metrics.Latency.Count > metrics.Count {
			t.Fatalf("%s metrics = %+v", operation, metrics)
		}
		count += metrics.Count
		frequencySum += metrics.Frequency
		offeredRateSum += metrics.OfferedRatePerSec
	}
	if count != result.Hiccups.Histogram.Count {
		t.Fatalf("operation count = %d, histogram count = %d", count, result.Hiccups.Histogram.Count)
	}
	if math.Abs(frequencySum-1) > 1e-12 {
		t.Fatalf("frequency sum = %f, want 1", frequencySum)
	}
	if math.Abs(offeredRateSum-float64(scenario.HiccupRate)) > 1e-6 {
		t.Fatalf("offered rate sum = %f, want %d", offeredRateSum, scenario.HiccupRate)
	}
	if result.Hiccups.ByOperation["move"].Count == 0 {
		t.Fatal("move metrics missing")
	}
}

func TestRunHiccupRejectsMultipleMatchingEngines(t *testing.T) {
	scenario, ok := FindScenario("hiccup_margin")
	if !ok {
		t.Fatal("hiccup_margin scenario not found")
	}
	scenario.Performance.MatchingEngines = 2
	scenario.Plan.PrefillOrders = 10
	scenario.Plan.BenchmarkCommands = 20
	scenario.HiccupCycles = 1
	scenario.WarmupCycles = 0

	_, err := Run(context.Background(), scenario, RunOptions{
		Scale: ScaleFull,
		Seed:  23,
	})
	if err == nil {
		t.Fatal("expected multi-worker hiccup to fail")
	}
}

func BenchmarkCommandOperationMetricsRecordCompletion(b *testing.B) {
	commands := make([]Command, 1024)
	for i := range commands {
		commands[i] = Command{Kind: CommandMove, Seq: uint64(i + 1)}
	}
	metrics := newCommandOperationMetrics(commands, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		metrics.recordCompletion(int64(i + 1))
	}
}
