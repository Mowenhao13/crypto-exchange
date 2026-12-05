package exchangecore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func runJournaling(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*JournalingReport, ValidationReport, error) {
	iterations := maxInt(1, scenario.Iterations)
	report := &JournalingReport{Iterations: make([]JournalingIteration, 0, iterations)}
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "snapshot_plus_journal_replay_state_hash",
	}
	var expectedHash uint64
	haveExpected := false

	for iteration := 0; iteration < iterations; iteration++ {
		journalRoot, err := os.MkdirTemp("", fmt.Sprintf("exchangecore-journal-%s-*", scenario.ID))
		if err != nil {
			return nil, validation, err
		}
		snapshotRoot, err := os.MkdirTemp("", fmt.Sprintf("exchangecore-journal-snapshot-%s-*", scenario.ID))
		if err != nil {
			_ = os.RemoveAll(journalRoot)
			return nil, validation, err
		}

		engine, err := NewEngine(scenario.Plan, EngineOptions{
			MatchingEngines:           scenario.Performance.MatchingEngines,
			RingBufferSize:            scenario.Performance.RingBufferSize,
			GroupCommitSize:           scenario.Performance.MessagesInGroupLimit,
			Journaling:                true,
			JournalRoot:               journalRoot,
			JournalWriteMode:          journalWriteModeForFamily(scenario.Family),
			OrderPoolCapacityBySymbol: recommendedOrderPoolCapacities(workload),
		})
		if err != nil {
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		if _, err := engine.ExecuteBatch(ctx, workload.Fill); err != nil {
			engine.Close()
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		startIndexes, err := engine.JournalIndexes()
		if err != nil {
			engine.Close()
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		snapshot := engine.Snapshot()
		if _, err := writeSnapshots(snapshotRoot, snapshot); err != nil {
			engine.Close()
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}

		forceGC()
		originalStarted := time.Now()
		originalHash, err := executeInGroups(
			ctx,
			engine,
			workload.Benchmark,
			scenario.Performance.MessagesInGroupLimit,
		)
		originalDuration := time.Since(originalStarted)
		paths := engine.JournalPaths()
		engine.Close()
		if err != nil {
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		journalBytes := directoryBytes(journalRoot)

		loaded, err := readSnapshots(snapshotRoot, len(snapshot))
		if err != nil {
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		restored, _, err := newRestoredEngine(scenario, loaded)
		if err != nil {
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}

		replayStarted := time.Now()
		err = restored.ReplayJournalsFrom(paths, startIndexes)
		replayDuration := time.Since(replayStarted)
		if err != nil {
			restored.Close()
			_ = os.RemoveAll(journalRoot)
			_ = os.RemoveAll(snapshotRoot)
			return nil, validation, err
		}
		replayedHash, err := restored.Hash()
		restored.Close()
		_ = os.RemoveAll(journalRoot)
		_ = os.RemoveAll(snapshotRoot)
		if err != nil {
			return nil, validation, err
		}
		if replayedHash != originalHash {
			return nil, validation, fmt.Errorf(
				"benchmark: journal replay hash original=%d replayed=%d",
				originalHash,
				replayedHash,
			)
		}
		if !haveExpected {
			expectedHash = originalHash
			haveExpected = true
		} else if originalHash != expectedHash {
			return nil, validation, fmt.Errorf("benchmark: journaling nondeterministic state hash")
		}

		originalMPS := float64(len(workload.Benchmark)) / originalDuration.Seconds() / 1_000_000
		replayMPS := float64(len(workload.Benchmark)) / replayDuration.Seconds() / 1_000_000
		report.Iterations = append(report.Iterations, JournalingIteration{
			Iteration:        iteration,
			JournalBytes:     journalBytes,
			WriteDurationNS:  originalDuration.Nanoseconds(),
			ReplayDurationNS: replayDuration.Nanoseconds(),
			OriginalMPS:      originalMPS,
			ReplayMPS:        replayMPS,
			ReplayRatio:      replayMPS / originalMPS,
			StateHash:        originalHash,
		})
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return report, validation, nil
}

func directoryBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		info, infoErr := entry.Info()
		if infoErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}
