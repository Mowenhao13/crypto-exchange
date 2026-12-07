package exchangecore

import (
	"context"
	"fmt"
	"testing"
	"time"

	persistencecommand "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

func TestJournalBatchLimitExpandsForBacklog(t *testing.T) {
	const (
		baseGroupSize  = 256
		burstGroupSize = 4096
	)
	worker := &engineWorker{
		groupCommitSize:  baseGroupSize,
		burstGroupSize:   burstGroupSize,
		maxGroupDuration: 10 * time.Microsecond,
		taskRing:         mpsc.New[taskRequest](2 * burstGroupSize),
		spaceAvailable:   make(chan struct{}, 1),
	}
	for range 2 * burstGroupSize {
		if !worker.taskRing.TryEnqueue(taskRequest{}) {
			t.Fatal("failed to fill backlog")
		}
	}
	first, status := worker.taskRing.TryDequeue()
	if status != mpsc.DequeueReady {
		t.Fatalf("dequeue status=%s, want READY", status)
	}
	if got := worker.nextJournalBatchLimit(); got != burstGroupSize {
		t.Fatalf("batch limit=%d, want %d", got, burstGroupSize)
	}
	tasks := worker.collectTaskBatch(
		make([]taskRequest, 0, burstGroupSize),
		first,
		burstGroupSize,
		false,
	)
	if len(tasks) != burstGroupSize {
		t.Fatalf("collected tasks=%d, want %d", len(tasks), burstGroupSize)
	}
}

func TestAsyncJournalPipelineMatchesInMemoryState(t *testing.T) {
	plan := DataPlan{
		Name:                   "async-journal-pipeline-test",
		Symbols:                4,
		Users:                  128,
		Accounts:               256,
		PrefillOrders:          200,
		BenchmarkCommands:      2_000,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 50,
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 23))
	if err != nil {
		t.Fatal(err)
	}
	orderPoolCapacities := recommendedOrderPoolCapacities(workload)

	inMemory, err := NewEngine(plan, EngineOptions{
		MatchingEngines:           2,
		RingBufferSize:            4096,
		OrderPoolCapacityBySymbol: orderPoolCapacities,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inMemory.ExecuteBatch(context.Background(), workload.Fill); err != nil {
		inMemory.Close()
		t.Fatal(err)
	}
	expectedHash, err := inMemory.ExecuteBatch(context.Background(), workload.Benchmark)
	inMemory.Close()
	if err != nil {
		t.Fatal(err)
	}

	for _, depth := range []int{2, 4} {
		depth := depth
		t.Run(fmt.Sprintf("depth-%d", depth), func(t *testing.T) {
			engine, err := NewEngine(plan, EngineOptions{
				MatchingEngines:           2,
				RingBufferSize:            4096,
				GroupCommitSize:           64,
				Journaling:                true,
				JournalRoot:               t.TempDir(),
				JournalWriteMode:          "async",
				JournalPipelineDepth:      depth,
				MaxGroupDuration:          50 * time.Microsecond,
				OrderPoolCapacityBySymbol: orderPoolCapacities,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()

			if _, err := engine.ExecuteBatch(context.Background(), workload.Fill); err != nil {
				t.Fatal(err)
			}
			completion := make(chan error, len(workload.Benchmark))
			for _, command := range workload.Benchmark {
				if err := engine.Submit(context.Background(), command, completion); err != nil {
					t.Fatal(err)
				}
			}
			for range workload.Benchmark {
				if err := <-completion; err != nil {
					t.Fatalf("command completion failed: %v", err)
				}
			}

			hash, err := engine.Hash()
			if err != nil {
				t.Fatal(err)
			}
			if hash != expectedHash {
				t.Fatalf("async depth=%d hash=%d, want %d", depth, hash, expectedHash)
			}
			batches, records := engine.JournalStats()
			wantRecords := uint64(len(workload.Fill) + len(workload.Benchmark))
			if records != wantRecords {
				t.Fatalf("journal records=%d, want %d", records, wantRecords)
			}
			if batches == 0 {
				t.Fatal("journal writer committed no batches")
			}
			t.Logf(
				"depth=%d journal_batches=%d journal_records=%d records_per_batch=%.1f",
				depth,
				batches,
				records,
				float64(records)/float64(batches),
			)

			paths := engine.JournalPaths()
			engine.Close()
			replay, err := NewEngine(plan, EngineOptions{
				MatchingEngines:           2,
				RingBufferSize:            4096,
				OrderPoolCapacityBySymbol: orderPoolCapacities,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			for workerID, path := range paths {
				journal, err := persistencecommand.Open(path, wal.Options{
					WriteMode: wal.WriteModeInline,
				})
				if err != nil {
					t.Fatal(err)
				}
				err = journal.ReplayFrom(0, func(_ uint64, command persistencecommand.Command) error {
					return replay.workers[workerID].executor.applyPrimitive(command)
				})
				closeErr := journal.Close()
				if err != nil {
					t.Fatal(err)
				}
				if closeErr != nil {
					t.Fatal(closeErr)
				}
			}
			replayHash, err := replay.Hash()
			if err != nil {
				t.Fatal(err)
			}
			if replayHash != expectedHash {
				t.Fatalf(
					"replayed depth=%d hash=%d, want %d",
					depth,
					replayHash,
					expectedHash,
				)
			}
		})
	}
}

func TestAsyncJournalPipelineFlushesPartialBatchByTime(t *testing.T) {
	plan := DataPlan{
		Name:                   "async-journal-partial-batch-test",
		Symbols:                1,
		Users:                  16,
		Accounts:               32,
		BenchmarkCommands:      1,
		SymbolMode:             SymbolSpot,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 1,
	}
	orderPoolCapacities := []int{2}
	engine, err := NewEngine(plan, EngineOptions{
		MatchingEngines:           1,
		RingBufferSize:            8,
		GroupCommitSize:           256,
		Journaling:                true,
		JournalRoot:               t.TempDir(),
		JournalWriteMode:          "async",
		JournalPipelineDepth:      4,
		MaxGroupDuration:          10 * time.Millisecond,
		OrderPoolCapacityBySymbol: orderPoolCapacities,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	result := make(chan error, 1)
	go func() {
		result <- engine.SubmitSync(context.Background(), Command{
			Seq:       1,
			OrderID:   1,
			UserID:    1,
			Symbol:    0,
			Kind:      CommandPlace,
			OrderType: BenchmarkGTC,
			Bid:       true,
			Price:     1_000,
			Size:      1,
			Timestamp: time.Now().UnixNano(),
		})
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("SubmitSync failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("partial journal batch did not flush after max group duration")
	}
	batches, records := engine.JournalStats()
	if batches != 1 || records != 1 {
		t.Fatalf("journal batches=%d records=%d, want 1/1", batches, records)
	}
}

func TestEngineCloseDrainsAsyncJournalPipeline(t *testing.T) {
	plan := DataPlan{
		Name:                   "async-journal-close-drain-test",
		Symbols:                2,
		Users:                  64,
		Accounts:               128,
		PrefillOrders:          100,
		BenchmarkCommands:      750,
		SymbolMode:             SymbolMixed,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 50,
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(plan, 23))
	if err != nil {
		t.Fatal(err)
	}
	orderPoolCapacities := recommendedOrderPoolCapacities(workload)

	inMemory, err := NewEngine(plan, EngineOptions{
		MatchingEngines:           2,
		RingBufferSize:            1024,
		OrderPoolCapacityBySymbol: orderPoolCapacities,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inMemory.ExecuteBatch(context.Background(), workload.Fill); err != nil {
		inMemory.Close()
		t.Fatal(err)
	}
	expectedHash, err := inMemory.ExecuteBatch(context.Background(), workload.Benchmark)
	inMemory.Close()
	if err != nil {
		t.Fatal(err)
	}

	engine, err := NewEngine(plan, EngineOptions{
		MatchingEngines:           2,
		RingBufferSize:            64,
		GroupCommitSize:           32,
		Journaling:                true,
		JournalRoot:               t.TempDir(),
		JournalWriteMode:          "async",
		JournalPipelineDepth:      4,
		MaxGroupDuration:          20 * time.Microsecond,
		OrderPoolCapacityBySymbol: orderPoolCapacities,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ExecuteBatch(context.Background(), workload.Fill); err != nil {
		engine.Close()
		t.Fatal(err)
	}

	completion := make(chan error, len(workload.Benchmark))
	for _, command := range workload.Benchmark {
		if err := engine.Submit(context.Background(), command, completion); err != nil {
			engine.Close()
			t.Fatal(err)
		}
	}
	engine.Close()
	for range workload.Benchmark {
		if err := <-completion; err != nil {
			t.Fatalf("command completion failed during close drain: %v", err)
		}
	}
	hash, err := engine.Hash()
	if err != nil {
		t.Fatal(err)
	}
	if hash != expectedHash {
		t.Fatalf("closed pipeline hash=%d, want %d", hash, expectedHash)
	}
}
