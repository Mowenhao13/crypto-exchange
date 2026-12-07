//go:build perf

package exchangecore

import (
	"context"
	"os"
	"sort"
	"testing"
)

func TestExchangeCoreThroughputPerf(t *testing.T) {
	runFamilyTests(t, FamilyThroughput)
}

func TestExchangeCoreLatencyPerf(t *testing.T) {
	runFamilyTests(t, FamilyLatency)
}

func TestExchangeCoreCommandLatencyPerf(t *testing.T) {
	runFamilyTests(t, FamilyCommandLatency)
}

func TestExchangeCoreAvalanchePerf(t *testing.T) {
	runFamilyTests(t, FamilyAvalanche)
}

func TestExchangeCoreHiccupPerf(t *testing.T) {
	runFamilyTests(t, FamilyHiccup)
}

func TestExchangeCorePersistencePerf(t *testing.T) {
	runFamilyTests(t, FamilyPersistence)
}

func TestExchangeCoreJournalingPerf(t *testing.T) {
	runFamilyTests(t, FamilyJournaling)
}

func TestExchangeCoreLatencyJournalingPerf(t *testing.T) {
	runFamilyTests(t, FamilyLatencyJournaling)
}

func TestExchangeCoreThroughputJournalingPerf(t *testing.T) {
	runFamilyTests(t, FamilyThroughputJournaling)
}

func TestExchangeCoreOrderBookPerf(t *testing.T) {
	runFamilyTests(t, FamilyOrderBookThroughput)
}

func runFamilyTests(t *testing.T, family Family) {
	t.Helper()
	scale := Scale(os.Getenv("BENCH_SCALE"))
	if scale == "" {
		scale = ScaleSmoke
	}
	scenarioFilter := os.Getenv("BENCH_SCENARIO")
	for _, scenario := range FilterScenarios(family) {
		scenario := scenario
		if scenarioFilter != "" && scenario.ID != scenarioFilter {
			continue
		}
		t.Run(scenario.ID, func(t *testing.T) {
			result, err := Run(context.Background(), scenario, RunOptions{Scale: scale, Seed: 23})
			if err != nil {
				t.Fatal(err)
			}
			if !result.Validation.Passed {
				t.Fatalf("validation failed: %+v", result.Validation)
			}
			t.Logf(
				"family=%s scale=%s duration=%s workload=%+v validation=%+v",
				result.Scenario.Family,
				result.Scale,
				result.Duration,
				result.Workload,
				result.Validation,
			)
			if result.Throughput != nil {
				t.Logf(
					"throughput median=%.3f M/s stdev=%.3f min=%.3f max=%.3f",
					result.Throughput.MedianMPS,
					result.Throughput.StdevMPS,
					result.Throughput.MinMPS,
					result.Throughput.MaxMPS,
				)
			}
			if result.Latency != nil && len(result.Latency.Rates) > 0 {
				last := result.Latency.Rates[len(result.Latency.Rates)-1]
				t.Logf(
					"latency target=%d achieved=%.0f p50=%.3fms p99=%.3fms p99.99=%.3fms max=%.3fms",
					last.TargetTPS,
					last.AchievedTPS,
					float64(last.Histogram.P50NS)/1e6,
					float64(last.Histogram.P99NS)/1e6,
					float64(last.Histogram.P9999NS)/1e6,
					float64(last.Histogram.MaxNS)/1e6,
				)
			}
			if result.CommandLatency != nil {
				t.Logf(
					"command latency p50=%.3fus p90=%.3fus p99=%.3fus p99.99=%.3fus worst=%.3fus",
					float64(result.CommandLatency.Overall.P50NS)/1e3,
					float64(result.CommandLatency.Overall.P90NS)/1e3,
					float64(result.CommandLatency.Overall.P99NS)/1e3,
					float64(result.CommandLatency.Overall.P9999NS)/1e3,
					float64(result.CommandLatency.Overall.MaxNS)/1e3,
				)
				for operation, histogram := range result.CommandLatency.ByOperation {
					t.Logf(
						"command latency operation=%s p50=%.3fus p99=%.3fus worst=%.3fus",
						operation,
						float64(histogram.P50NS)/1e3,
						float64(histogram.P99NS)/1e3,
						float64(histogram.MaxNS)/1e3,
					)
				}
			}
			if result.Hiccups != nil {
				t.Logf(
					"hiccups count=%d threshold=%.3fms worst=%.3fms p99=%.3fms latency_sample_stride=%d",
					result.Hiccups.HiccupCount,
					float64(result.Hiccups.ThresholdNS)/1e6,
					float64(result.Hiccups.MaxHiccupNS)/1e6,
					float64(result.Hiccups.Histogram.P99NS)/1e6,
					result.Hiccups.LatencySampleStride,
				)
				operations := make([]string, 0, len(result.Hiccups.ByOperation))
				for operation := range result.Hiccups.ByOperation {
					operations = append(operations, operation)
				}
				sort.Strings(operations)
				for _, operation := range operations {
					metrics := result.Hiccups.ByOperation[operation]
					t.Logf(
						"hiccup operation=%s count=%d frequency=%.3f%% samples=%d p50=%.3fms p99=%.3fms worst=%.3fms",
						operation,
						metrics.Count,
						metrics.Frequency*100,
						metrics.Latency.Count,
						float64(metrics.Latency.P50NS)/1e6,
						float64(metrics.Latency.P99NS)/1e6,
						float64(metrics.Latency.MaxNS)/1e6,
					)
				}
			}
			if result.Persistence != nil {
				for _, iteration := range result.Persistence.Iterations {
					loadRestore := iteration.LoadDurationNS + iteration.RestoreDurationNS
					if iteration.LoadRestoreDurationNS > 0 {
						loadRestore = iteration.LoadRestoreDurationNS
					}
					t.Logf(
						"persistence iter=%d snapshot_bytes=%d write=%.3fms load_restore=%.3fms original=%.3fM/s restored=%.3fM/s ratio=%.3f",
						iteration.Iteration,
						iteration.SnapshotBytes,
						float64(iteration.WriteDurationNS)/1e6,
						float64(loadRestore)/1e6,
						iteration.OriginalMPS,
						iteration.RestoredMPS,
						iteration.RestoredRatio,
					)
				}
			}
			if result.Journaling != nil {
				for _, iteration := range result.Journaling.Iterations {
					t.Logf(
						"journaling iter=%d journal_bytes=%d write=%.3fms replay=%.3fms original=%.3fM/s replay_mps=%.3fM/s ratio=%.3f",
						iteration.Iteration,
						iteration.JournalBytes,
						float64(iteration.WriteDurationNS)/1e6,
						float64(iteration.ReplayDurationNS)/1e6,
						iteration.OriginalMPS,
						iteration.ReplayMPS,
						iteration.ReplayRatio,
					)
				}
			}
		})
	}
}
