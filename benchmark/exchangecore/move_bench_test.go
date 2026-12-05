package exchangecore

import (
	"context"
	"runtime"
	"testing"
	"time"
)

const moveBenchmarkWarmupCommands = 512

type moveBenchmarkScale struct {
	name          string
	prefillOrders int
	commands      int
	priceRange    int
}

var moveBenchmarkScales = []moveBenchmarkScale{
	{name: "orders_1k", prefillOrders: 1_000, commands: 4_096, priceRange: 1_000},
	{name: "orders_10k", prefillOrders: 10_000, commands: 8_192, priceRange: 10_000},
	{name: "orders_50k", prefillOrders: 50_000, commands: 16_384, priceRange: 50_000},
	{name: "orders_100k", prefillOrders: 100_000, commands: 32_768, priceRange: 100_000},
	{name: "orders_300k", prefillOrders: 300_000, commands: 65_536, priceRange: 300_000},
}

func BenchmarkMoveCommand(b *testing.B) {
	for _, scale := range moveBenchmarkScales {
		scale := scale
		b.Run(scale.name, func(b *testing.B) {
			workload := newMoveBenchmarkWorkload(b, scale)

			b.Run("executor_command_move", func(b *testing.B) {
				engine := newMoveBenchmarkEngine(b, workload)
				executor := engine.workers[0].executor
				runMoveBenchmarkWarmup(b, workload, executor.execute)
				measureMoveLatency(b, workload, executor.execute)
			})
			b.Run("executor_command_move_throughput", func(b *testing.B) {
				engine := newMoveBenchmarkEngine(b, workload)
				executor := engine.workers[0].executor
				runMoveBenchmarkWarmup(b, workload, executor.execute)
				measureMoveThroughput(b, workload, executor.execute)
			})

			b.Run("engine_submit_sync", func(b *testing.B) {
				engine := newMoveBenchmarkEngine(b, workload)
				runMoveBenchmarkWarmup(b, workload, func(command Command) error {
					return engine.SubmitSync(context.Background(), command)
				})
				measureMoveLatency(b, workload, func(command Command) error {
					return engine.SubmitSync(context.Background(), command)
				})
			})
			b.Run("engine_submit_sync_throughput", func(b *testing.B) {
				engine := newMoveBenchmarkEngine(b, workload)
				execute := func(command Command) error {
					return engine.SubmitSync(context.Background(), command)
				}
				runMoveBenchmarkWarmup(b, workload, execute)
				measureMoveThroughput(b, workload, execute)
			})
		})
	}
}

func TestMoveBenchmarkWorkloadContainsOnlyMoveCommands(t *testing.T) {
	workload := newMoveBenchmarkWorkload(t, moveBenchmarkScales[0])
	if workload.Stats.Move != len(workload.Benchmark) {
		t.Fatalf(
			"move benchmark generation mismatch: moves=%d commands=%d",
			workload.Stats.Move,
			len(workload.Benchmark),
		)
	}
	for i, command := range workload.Benchmark {
		if command.Kind != CommandMove {
			t.Fatalf("command %d kind=%s, want move", i, command.Kind)
		}
	}
}

func TestNativeMoveMatchesLegacyCancelReinsertState(t *testing.T) {
	workload := newMoveBenchmarkWorkload(t, moveBenchmarkScales[0])

	native := newMoveBenchmarkEngine(t, workload)
	nativeHash, err := native.ExecuteBatch(context.Background(), workload.Benchmark)
	if err != nil {
		t.Fatal(err)
	}

	legacy := newMoveBenchmarkEngine(t, workload)
	executor := legacy.workers[0].executor
	for _, command := range workload.Benchmark {
		book, err := executor.bookForSymbol(command.Symbol)
		if err != nil {
			t.Fatal(err)
		}
		if err := book.CancelOrderByIDAt(command.OrderID, command.Timestamp); err != nil {
			t.Fatalf("legacy cancel seq=%d: %v", command.Seq, err)
		}
		spec, err := benchmarkOrderSpec(command, command.NewSize, command.Timestamp)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := book.PlaceLimitOrderSpec(command.Price, spec); err != nil {
			t.Fatalf("legacy reinsert seq=%d: %v", command.Seq, err)
		}
	}
	legacyHash, err := legacy.Hash()
	if err != nil {
		t.Fatal(err)
	}
	if nativeHash != legacyHash {
		t.Fatalf("native move hash=%d legacy cancel/reinsert hash=%d", nativeHash, legacyHash)
	}
}

func newMoveBenchmarkWorkload(tb testing.TB, scale moveBenchmarkScale) Workload {
	tb.Helper()

	plan := SingleSpotPlan()
	plan.Name = "move-command-benchmark-" + scale.name
	plan.PrefillOrders = scale.prefillOrders
	plan.BenchmarkCommands = scale.commands

	config := DefaultGeneratorConfig(plan, 23)
	config.PriceStart = 1_000_000
	config.PriceRange = float64(scale.priceRange)
	config.Mix = CommandMix{Move: 1}
	workload, err := GenerateWorkload(config)
	if err != nil {
		tb.Fatalf("generate move benchmark workload: %v", err)
	}
	return workload
}

func newMoveBenchmarkEngine(tb testing.TB, workload Workload) *Engine {
	tb.Helper()

	engine, err := NewEngine(workload.Plan, EngineOptions{
		MatchingEngines:           1,
		RingBufferSize:            2048,
		GroupCommitSize:           1,
		OrderPoolCapacityBySymbol: recommendedOrderPoolCapacities(workload),
	})
	if err != nil {
		tb.Fatalf("create move benchmark engine: %v", err)
	}
	tb.Cleanup(engine.Close)

	if len(workload.Fill) > 0 {
		if _, err := engine.ExecuteBatch(context.Background(), workload.Fill); err != nil {
			tb.Fatalf("prefill move benchmark engine: %v", err)
		}
	}
	return engine
}

func runMoveBenchmarkWarmup(
	b *testing.B,
	workload Workload,
	execute func(Command) error,
) {
	b.Helper()
	for i := 0; i < moveBenchmarkWarmupCommands; i++ {
		if err := execute(moveBenchmarkCommand(workload, i)); err != nil {
			b.Fatalf("warm up move command %d: %v", i, err)
		}
	}
}

func measureMoveLatency(
	b *testing.B,
	workload Workload,
	execute func(Command) error,
) {
	b.Helper()

	samples := make([]int64, b.N)
	runtime.GC()
	var memoryBefore runtime.MemStats
	runtime.ReadMemStats(&memoryBefore)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		started := time.Now()
		err := execute(moveBenchmarkCommand(workload, i))
		samples[i] = time.Since(started).Nanoseconds()
		if err != nil {
			b.Fatalf("execute move command %d: %v", i, err)
		}
	}
	b.StopTimer()
	var memoryAfterRun runtime.MemStats
	runtime.ReadMemStats(&memoryAfterRun)
	runtime.GC()
	var memoryInUse runtime.MemStats
	runtime.ReadMemStats(&memoryInUse)

	histogram := NewHistogram()
	for _, sample := range samples {
		histogram.RecordNanos(sample)
	}
	snapshot := histogram.Snapshot()
	b.ReportMetric(float64(snapshot.MeanNS), "mean-ns/op")
	b.ReportMetric(float64(snapshot.P50NS), "p50-ns/op")
	b.ReportMetric(float64(snapshot.P99NS), "p99-ns/op")
	b.ReportMetric(float64(snapshot.P999NS), "p999-ns/op")
	b.ReportMetric(float64(snapshot.MaxNS), "max-ns/op")
	b.ReportMetric(float64(memoryInUse.HeapAlloc), "heap-inuse-B")
	b.ReportMetric(float64(memoryInUse.HeapSys), "heap-sys-B")
	b.ReportMetric(float64(memoryAfterRun.NumGC-memoryBefore.NumGC), "gc-cycles")
}

func measureMoveThroughput(
	b *testing.B,
	workload Workload,
	execute func(Command) error,
) {
	b.Helper()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := execute(moveBenchmarkCommand(workload, i)); err != nil {
			b.Fatalf("execute move command %d: %v", i, err)
		}
	}
}

func moveBenchmarkCommand(workload Workload, iteration int) Command {
	command := workload.Benchmark[iteration%len(workload.Benchmark)]
	command.Seq = uint64(iteration + 1)
	command.Timestamp = int64(iteration + 1)
	return command
}
