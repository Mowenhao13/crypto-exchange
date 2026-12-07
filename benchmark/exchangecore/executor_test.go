package exchangecore

import (
	"context"
	"fmt"
	"runtime"
	"sync"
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

func TestWorkerIdleSpinLimitRespectsSchedulerBudget(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(previous)
	})

	for _, test := range []struct {
		workers int
		want    int
	}{
		{workers: 1, want: 0},
		{workers: 2, want: 0},
		{workers: 4, want: 1024},
		{workers: 6, want: 1024},
	} {
		test := test
		t.Run(fmt.Sprintf("workers-%d", test.workers), func(t *testing.T) {
			engine, err := NewEngine(DataPlan{Symbols: test.workers}, EngineOptions{
				MatchingEngines: test.workers,
				RingBufferSize:  64,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()

			for _, worker := range engine.workers {
				if worker.idleSpinLimit != test.want {
					t.Fatalf(
						"worker %d idle spin limit = %d, want %d",
						worker.id,
						worker.idleSpinLimit,
						test.want,
					)
				}
			}
		})
	}
}

func TestCommandCompletionTracksConcurrentErrors(t *testing.T) {
	const (
		workers = 4
		total   = 4096
	)
	completion := newCommandCompletion(total)
	var wait sync.WaitGroup
	wait.Add(workers)
	expectedErrors := 0
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer wait.Done()
			for command := worker; command < total; command += workers {
				var err error
				if command%5 == 0 {
					err = fmt.Errorf("command %d failed", command)
				}
				completion.complete(err)
			}
		}()
	}
	for command := 0; command < total; command++ {
		if command%5 == 0 {
			expectedErrors++
		}
	}
	wait.Wait()
	if got := completion.wait(); got != expectedErrors {
		t.Fatalf("completion errors = %d, want %d", got, expectedErrors)
	}
}

func TestJournaledPipelineProducesSameStateAsInMemoryExecution(t *testing.T) {
	plan := DataPlan{
		Name:                   "journal-pipeline-test",
		Symbols:                32,
		Users:                  512,
		Accounts:               1024,
		PrefillOrders:          500,
		BenchmarkCommands:      5_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 50,
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 23))
	if err != nil {
		t.Fatal(err)
	}

	run := func(journaling bool) uint64 {
		options := EngineOptions{
			MatchingEngines:           2,
			RingBufferSize:            4096,
			GroupCommitSize:           128,
			Journaling:                journaling,
			OrderPoolCapacityBySymbol: recommendedOrderPoolCapacities(workload),
		}
		if journaling {
			options.JournalRoot = t.TempDir()
		}
		engine, err := NewEngine(plan, options)
		if err != nil {
			t.Fatal(err)
		}
		defer engine.Close()
		if _, err := engine.ExecuteBatch(context.Background(), workload.Fill); err != nil {
			t.Fatal(err)
		}
		if journaling {
			if err := engine.ExecuteJournaled(context.Background(), workload.Benchmark, 128); err != nil {
				t.Fatal(err)
			}
		} else if _, err := engine.ExecuteBatch(context.Background(), workload.Benchmark); err != nil {
			t.Fatal(err)
		}
		hash, err := engine.Hash()
		if err != nil {
			t.Fatal(err)
		}
		return hash
	}

	inMemoryHash := run(false)
	journaledHash := run(true)
	if journaledHash != inMemoryHash {
		t.Fatalf("journaled hash=%d in-memory hash=%d", journaledHash, inMemoryHash)
	}
}

func TestWorkerIdleSpinLimitOverride(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(previous)
	})

	for _, test := range []struct {
		override int
		want     int
	}{
		{override: 1_024, want: 1_024},
		{override: 0, want: 0},
	} {
		engine, err := NewEngine(DataPlan{Symbols: 1}, EngineOptions{
			MatchingEngines:     1,
			RingBufferSize:      8,
			WorkerIdleSpinLimit: test.override,
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := engine.workers[0].idleSpinLimit; got != test.want {
			engine.Close()
			t.Fatalf("override=%d idle spin=%d, want %d", test.override, got, test.want)
		}
		engine.Close()
	}
}
