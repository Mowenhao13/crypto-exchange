package exchangecore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	persistencesnapshot "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
)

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
		engine, cleanup, err := newPreparedEngine(ctx, scenario, workload.Fill, iteration)
		if err != nil {
			return nil, validation, err
		}
		forceGC()
		snapshot := engine.Snapshot()
		prefillHash, err := engine.Hash()
		if err != nil {
			engine.Close()
			cleanup()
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
			return nil, validation, fmt.Errorf("benchmark: persistence original workload: %w", err)
		}

		root, err := os.MkdirTemp("", fmt.Sprintf("exchangecore-snapshot-%s-*", scenario.ID))
		if err != nil {
			engine.Close()
			cleanup()
			return nil, validation, err
		}

		writeStarted := time.Now()
		snapshotBytes, err := writeSnapshots(root, snapshot)
		writeDuration := time.Since(writeStarted)
		if err != nil {
			engine.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}

		loadStarted := time.Now()
		loaded, err := readSnapshots(root, len(snapshot))
		loadDuration := time.Since(loadStarted)
		if err != nil {
			engine.Close()
			cleanup()
			_ = os.RemoveAll(root)
			return nil, validation, err
		}

		engine.Close()
		restored, restoreDuration, err := newRestoredEngine(scenario, loaded)
		if err != nil {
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
			Iteration:         iteration,
			SnapshotBytes:     snapshotBytes,
			WriteDurationNS:   writeDuration.Nanoseconds(),
			LoadDurationNS:    loadDuration.Nanoseconds(),
			RestoreDurationNS: restoreDuration.Nanoseconds(),
			OriginalMPS:       originalMPS,
			RestoredMPS:       restoredMPS,
			RestoredRatio:     restoredMPS / originalMPS,
			StateHash:         originalHash,
		})
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return report, validation, nil
}

func newRestoredEngine(
	scenario Scenario,
	snapshot EngineSnapshot,
) (*Engine, time.Duration, error) {
	engine, err := NewEngine(scenario.Plan, EngineOptions{
		MatchingEngines: scenario.Performance.MatchingEngines,
		RingBufferSize:  scenario.Performance.RingBufferSize,
		GroupCommitSize: scenario.Performance.MessagesInGroupLimit,
	})
	if err != nil {
		return nil, 0, err
	}
	started := time.Now()
	if err := engine.Restore(snapshot); err != nil {
		engine.Close()
		return nil, 0, err
	}
	return engine, time.Since(started), nil
}

func writeSnapshots(root string, snapshot EngineSnapshot) (int64, error) {
	symbols := make([]int, 0, len(snapshot))
	for symbol := range snapshot {
		symbols = append(symbols, symbol)
	}
	sort.Ints(symbols)

	var total int64
	for _, symbol := range symbols {
		dir := filepath.Join(root, marketName(symbol))
		store, err := persistencesnapshot.NewStore(dir)
		if err != nil {
			return total, err
		}
		err = store.Write(persistencesnapshot.Snapshot{
			Market:    marketName(symbol),
			WALIndex:  1,
			Timestamp: time.Now().UnixNano(),
			Book:      snapshot[symbol],
		})
		if closeErr := store.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return total, fmt.Errorf("benchmark: write snapshot symbol=%d: %w", symbol, err)
		}
		info, err := os.Stat(store.Path())
		if err != nil {
			return total, err
		}
		total += info.Size()
	}
	return total, nil
}

func readSnapshots(root string, expectedSymbols int) (EngineSnapshot, error) {
	result := make(EngineSnapshot, expectedSymbols)
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		store, err := persistencesnapshot.NewStore(filepath.Join(root, entry.Name()))
		if err != nil {
			return nil, err
		}
		snapshot, loadErr := store.Load()
		closeErr := store.Close()
		if loadErr != nil {
			return nil, loadErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		var symbol int
		if _, err := fmt.Sscanf(entry.Name(), "S%d", &symbol); err != nil {
			return nil, fmt.Errorf("benchmark: parse snapshot market %q: %w", entry.Name(), err)
		}
		result[symbol] = snapshot.Book
	}
	if len(result) != expectedSymbols {
		return nil, fmt.Errorf(
			"benchmark: loaded snapshot symbols=%d expected=%d",
			len(result),
			expectedSymbols,
		)
	}
	return result, nil
}
