package exchangecore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	persistencesnapshot "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
)

const defaultSnapshotBufferSize = 256 << 10

func runPersistence(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*PersistenceReport, ValidationReport, error) {
	iterations := maxInt(1, scenario.Iterations)
	report := &PersistenceReport{Iterations: make([]PersistenceIteration, 0, iterations)}
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "disk_snapshot_round_trip_state_hash",
	}
	var expectedHash uint64
	haveExpected := false

	for iteration := 0; iteration < iterations; iteration++ {
		engine, cleanup, err := newPreparedEngine(ctx, scenario, workload, iteration)
		if err != nil {
			return nil, validation, err
		}
		forceGC()
		prefillHash, err := engine.Hash()
		if err != nil {
			engine.Close()
			cleanup()
			return nil, validation, err
		}

		root, err := os.MkdirTemp("", fmt.Sprintf("exchangecore-snapshot-%s-*", scenario.ID))
		if err != nil {
			engine.Close()
			cleanup()
			return nil, validation, err
		}

		writeStarted := time.Now()
		snapshotBytes, err := engine.WriteSnapshotBundleSet(ctx, root, 1)
		writeDuration := time.Since(writeStarted)
		if err != nil {
			engine.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}

		originalStarted := time.Now()
		originalHash, err := executeInGroups(
			ctx,
			engine,
			workload.Benchmark,
			scenario.Performance.MessagesInGroupLimit,
		)
		originalDuration := time.Since(originalStarted)
		if err != nil {
			engine.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, fmt.Errorf("benchmark: persistence original workload: %w", err)
		}

		engine.Close()
		restored, err := newEmptyEngine(scenario)
		if err != nil {
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}
		loadRestoreStarted := time.Now()
		_, err = restored.RestoreSnapshotBundleSet(ctx, root)
		loadRestoreDuration := time.Since(loadRestoreStarted)
		if err != nil {
			restored.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}
		forceGC()

		restoreHash, err := restored.Hash()
		if err != nil {
			restored.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}
		restoredStarted := time.Now()
		restoredHash, err := executeInGroups(
			ctx,
			restored,
			workload.Benchmark,
			scenario.Performance.MessagesInGroupLimit,
		)
		restoredDuration := time.Since(restoredStarted)
		restored.Close()
		cleanup()
		_ = os.RemoveAll(root)
		if err != nil {
			return nil, validation, fmt.Errorf("benchmark: persistence restored workload: %w", err)
		}
		if prefillHash != restoreHash {
			return nil, validation, fmt.Errorf(
				"benchmark: persistence restore hash prefill=%d restored=%d",
				prefillHash,
				restoreHash,
			)
		}
		if originalHash != restoredHash {
			return nil, validation, fmt.Errorf(
				"benchmark: persistence benchmark hash original=%d restored=%d",
				originalHash,
				restoredHash,
			)
		}
		if !haveExpected {
			expectedHash = originalHash
			haveExpected = true
		} else if originalHash != expectedHash {
			return nil, validation, fmt.Errorf("benchmark: persistence nondeterministic state hash")
		}

		originalMPS := float64(len(workload.Benchmark)) / originalDuration.Seconds() / 1_000_000
		restoredMPS := float64(len(workload.Benchmark)) / restoredDuration.Seconds() / 1_000_000
		report.Iterations = append(report.Iterations, PersistenceIteration{
			Iteration:             iteration,
			SnapshotBytes:         snapshotBytes,
			WriteDurationNS:       writeDuration.Nanoseconds(),
			LoadRestoreDurationNS: loadRestoreDuration.Nanoseconds(),
			OriginalMPS:           originalMPS,
			RestoredMPS:           restoredMPS,
			RestoredRatio:         restoredMPS / originalMPS,
			StateHash:             originalHash,
		})
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return report, validation, nil
}

func newEmptyEngine(scenario Scenario) (*Engine, error) {
	return NewEngine(scenario.Plan, EngineOptions{
		MatchingEngines: scenario.Performance.MatchingEngines,
		RingBufferSize:  scenario.Performance.RingBufferSize,
		GroupCommitSize: scenario.Performance.MessagesInGroupLimit,
	})
}

func (e *Engine) snapshotSources(walIndex uint64) []persistencesnapshot.BookSource {
	symbols := make([]int, 0, e.symbols)
	for _, worker := range e.workers {
		for symbol := range worker.executor.books {
			symbols = append(symbols, symbol)
		}
	}
	sort.Ints(symbols)
	now := time.Now().UnixNano()
	sources := make([]persistencesnapshot.BookSource, 0, len(symbols))
	for _, symbol := range symbols {
		worker := e.workers[symbol%len(e.workers)]
		sources = append(sources, persistencesnapshot.BookSource{
			Market:    marketName(symbol),
			WALIndex:  walIndex,
			Timestamp: now,
			Book:      worker.executor.books[symbol],
		})
	}
	return sources
}

// WriteSnapshotBundle streams the quiescent live books directly to Bundle V2.
func (e *Engine) WriteSnapshotBundle(
	ctx context.Context,
	path string,
	walIndex uint64,
) (int64, error) {
	return persistencesnapshot.WriteBundleStream(
		ctx,
		path,
		e.snapshotSources(walIndex),
		persistencesnapshot.StreamOptions{
			BufferSize: defaultSnapshotBufferSize,
			ChunkSize:  defaultSnapshotBufferSize,
			Validated:  true,
		},
	)
}

// WriteSnapshotBundleSet writes one Bundle V2 per matching worker. The
// benchmark is quiescent, so shards share the same logical snapshot point while
// encoding and fsync run concurrently.
func (e *Engine) WriteSnapshotBundleSet(
	ctx context.Context,
	root string,
	walIndex uint64,
) (int64, error) {
	type result struct {
		bytes int64
		err   error
	}
	results := make(chan result, len(e.workers))
	now := time.Now().UnixNano()
	for _, worker := range e.workers {
		worker := worker
		go func() {
			written, err := persistencesnapshot.WriteBundleStream(
				ctx,
				workerSnapshotBundlePath(root, worker.id),
				workerSnapshotSources(worker, walIndex, now),
				persistencesnapshot.StreamOptions{
					BufferSize: defaultSnapshotBufferSize,
					ChunkSize:  defaultSnapshotBufferSize,
					Validated:  true,
				},
			)
			results <- result{bytes: written, err: err}
		}()
	}
	var total int64
	for range e.workers {
		result := <-results
		if result.err != nil {
			return 0, result.err
		}
		total += result.bytes
	}
	return total, nil
}

func workerSnapshotSources(worker *engineWorker, walIndex uint64, timestamp int64) []persistencesnapshot.BookSource {
	symbols := make([]int, 0, len(worker.executor.books))
	for symbol := range worker.executor.books {
		symbols = append(symbols, symbol)
	}
	sort.Ints(symbols)
	sources := make([]persistencesnapshot.BookSource, 0, len(symbols))
	for _, symbol := range symbols {
		sources = append(sources, persistencesnapshot.BookSource{
			Market:    marketName(symbol),
			WALIndex:  walIndex,
			Timestamp: timestamp,
			Book:      worker.executor.books[symbol],
		})
	}
	return sources
}

func workerSnapshotBundlePath(root string, workerID int) string {
	return filepath.Join(root, fmt.Sprintf("snapshot-worker-%03d.bundle", workerID))
}

// RestoreSnapshotBundle streams every market directly into its empty target
// orderbook.
func (e *Engine) RestoreSnapshotBundle(ctx context.Context, path string) (int64, error) {
	seen := make(map[int]struct{}, e.symbols)
	headers, read, err := persistencesnapshot.ReadBundleStream(
		ctx,
		path,
		e.symbols,
		func(header persistencesnapshot.Header) (*engine.Orderbook, error) {
			var symbol int
			if _, err := fmt.Sscanf(header.Market, "S%d", &symbol); err != nil {
				return nil, fmt.Errorf("benchmark: parse snapshot market %q: %w", header.Market, err)
			}
			if symbol < 0 || symbol >= e.symbols {
				return nil, fmt.Errorf("benchmark: snapshot symbol %d out of range", symbol)
			}
			if _, exists := seen[symbol]; exists {
				return nil, fmt.Errorf("benchmark: duplicate snapshot symbol %d", symbol)
			}
			seen[symbol] = struct{}{}
			worker := e.workers[symbol%len(e.workers)]
			book := worker.executor.books[symbol]
			if book == nil {
				return nil, fmt.Errorf("benchmark: snapshot symbol %d has no target book", symbol)
			}
			return book, nil
		},
		persistencesnapshot.StreamOptions{
			BufferSize: defaultSnapshotBufferSize,
			ChunkSize:  defaultSnapshotBufferSize,
			Validated:  true,
		},
	)
	if err != nil {
		return 0, fmt.Errorf("benchmark: restore snapshot bundle: %w", err)
	}
	if len(headers) != e.symbols || len(seen) != e.symbols {
		return 0, fmt.Errorf(
			"benchmark: restored symbols=%d headers=%d expected=%d",
			len(seen),
			len(headers),
			e.symbols,
		)
	}
	return read, nil
}

// RestoreSnapshotBundleSet restores per-worker bundles concurrently.
func (e *Engine) RestoreSnapshotBundleSet(ctx context.Context, root string) (int64, error) {
	type result struct {
		bytes int64
		err   error
	}
	results := make(chan result, len(e.workers))
	var wait sync.WaitGroup
	for _, worker := range e.workers {
		worker := worker
		wait.Add(1)
		go func() {
			defer wait.Done()
			seen := make(map[int]struct{}, len(worker.executor.books))
			_, read, err := persistencesnapshot.ReadBundleStream(
				ctx,
				workerSnapshotBundlePath(root, worker.id),
				len(worker.executor.books),
				func(header persistencesnapshot.Header) (*engine.Orderbook, error) {
					var symbol int
					if _, err := fmt.Sscanf(header.Market, "S%d", &symbol); err != nil {
						return nil, fmt.Errorf("benchmark: parse snapshot market %q: %w", header.Market, err)
					}
					if symbol%len(e.workers) != worker.id {
						return nil, fmt.Errorf("benchmark: symbol %d belongs to another worker", symbol)
					}
					if _, exists := seen[symbol]; exists {
						return nil, fmt.Errorf("benchmark: duplicate snapshot symbol %d", symbol)
					}
					seen[symbol] = struct{}{}
					return worker.executor.books[symbol], nil
				},
				persistencesnapshot.StreamOptions{
					BufferSize: defaultSnapshotBufferSize,
					ChunkSize:  defaultSnapshotBufferSize,
					Validated:  true,
				},
			)
			if err == nil && len(seen) != len(worker.executor.books) {
				err = fmt.Errorf(
					"benchmark: worker %d restored symbols=%d expected=%d",
					worker.id,
					len(seen),
					len(worker.executor.books),
				)
			}
			results <- result{bytes: read, err: err}
		}()
	}
	wait.Wait()
	close(results)
	var total int64
	for result := range results {
		if result.err != nil {
			return 0, fmt.Errorf("benchmark: restore snapshot bundle set: %w", result.err)
		}
		total += result.bytes
	}
	return total, nil
}
