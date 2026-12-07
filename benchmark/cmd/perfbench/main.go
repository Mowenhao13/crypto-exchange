package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/benchmark/exchangecore"
)

func main() {
	list := flag.Bool("list", false, "list scenarios and exit")
	jsonList := flag.Bool("json", false, "emit scenario list as JSON")
	family := flag.String("family", "all", "scenario family or all")
	scenarioID := flag.String("scenario", "", "run one scenario id")
	scaleValue := flag.String("scale", "smoke", "smoke or full")
	seed := flag.Int64("seed", 23, "deterministic workload seed")
	output := flag.String("out", "results", "output directory")
	iterations := flag.Int("iterations", 0, "override iteration count")
	commandIterations := flag.Int("command-iterations", 0, "override per-command iteration count")
	warmupCycles := flag.Int("warmup-cycles", 0, "override warmup cycle count")
	maxLatencyRates := flag.Int("max-latency-rates", 0, "override maximum offered-rate levels")
	latencyStartRate := flag.Int("latency-start-rate", 0, "override initial offered rate")
	latencyRateStep := flag.Int("latency-rate-step", 0, "override offered-rate step")
	hiccupCycles := flag.Int("hiccup-cycles", 0, "override hiccup cycle count")
	gomaxprocs := flag.Int("gomaxprocs", runtime.GOMAXPROCS(0), "Go scheduler P count")
	gogc := flag.Int("gogc", 100, "GOGC percentage")
	journalWriteMode := flag.String("journal-write-mode", "", "override journal mode: inline or async")
	journalPipelineDepth := flag.Int("journal-pipeline-depth", 0, "override async journal in-flight depth")
	journalBurstGroupSize := flag.Int("journal-burst-group-size", 0, "override backlog burst batch size")
	journalMaxGroupDuration := flag.Duration("journal-max-group-duration", 0, "override maximum journal batch wait")
	cpuProfile := flag.String("cpuprofile", "", "write CPU profile")
	memProfile := flag.String("memprofile", "", "write heap profile after all scenarios")
	flag.Parse()

	writeMode := strings.ToLower(strings.TrimSpace(*journalWriteMode))
	if writeMode != "" && writeMode != "inline" && writeMode != "async" {
		fmt.Fprintf(os.Stderr, "journal-write-mode must be inline or async\n")
		os.Exit(2)
	}
	if *gomaxprocs < 1 ||
		*gogc < -1 ||
		*journalPipelineDepth < 0 ||
		*journalBurstGroupSize < 0 ||
		*journalMaxGroupDuration < 0 {
		fmt.Fprintf(os.Stderr, "gomaxprocs must be positive and override values must not be negative\n")
		os.Exit(2)
	}
	runtime.GOMAXPROCS(*gomaxprocs)
	debug.SetGCPercent(*gogc)
	stopCPU, err := startCPUProfile(*cpuProfile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer stopCPU()

	scenarios := exchangecore.Scenarios()
	if *scenarioID != "" {
		scenario, ok := exchangecore.FindScenario(*scenarioID)
		if !ok {
			fmt.Fprintf(os.Stderr, "unknown scenario: %s\n", *scenarioID)
			os.Exit(2)
		}
		scenarios = []exchangecore.Scenario{scenario}
	} else if exchangecore.Family(strings.TrimSpace(*family)) != "all" {
		scenarios = exchangecore.FilterScenarios(exchangecore.Family(strings.TrimSpace(*family)))
		if len(scenarios) == 0 {
			fmt.Fprintf(os.Stderr, "no scenarios for family %q\n", *family)
			os.Exit(2)
		}
	}

	if *list {
		if *jsonList {
			encoded, err := json.MarshalIndent(scenarios, "", "  ")
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			fmt.Println(string(encoded))
			return
		}
		fmt.Printf("%-42s %-24s %-16s %12s %12s\n", "SCENARIO", "FAMILY", "PLAN", "COMMANDS", "PREFILL")
		for _, scenario := range scenarios {
			fmt.Printf(
				"%-42s %-24s %-16s %12d %12d\n",
				scenario.ID,
				scenario.Family,
				scenario.Plan.Name,
				scenario.Plan.BenchmarkCommands,
				scenario.Plan.PrefillOrders,
			)
		}
		return
	}

	scale := exchangecore.Scale(strings.TrimSpace(*scaleValue))
	if scale != exchangecore.ScaleSmoke && scale != exchangecore.ScaleFull {
		fmt.Fprintf(os.Stderr, "scale must be smoke or full\n")
		os.Exit(2)
	}
	if err := os.MkdirAll(*output, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	failed := false
	for _, base := range scenarios {
		scenario := base
		if *iterations > 0 {
			scenario.Iterations = *iterations
		}
		if *commandIterations > 0 {
			scenario.CommandIterations = *commandIterations
		}
		if *warmupCycles > 0 {
			scenario.WarmupCycles = *warmupCycles
		}
		if *maxLatencyRates > 0 {
			scenario.MaxLatencyRates = *maxLatencyRates
		}
		if *latencyStartRate > 0 {
			scenario.LatencyStartRate = *latencyStartRate
		}
		if *latencyRateStep > 0 {
			scenario.LatencyRateStep = *latencyRateStep
		}
		if *hiccupCycles > 0 {
			scenario.HiccupCycles = *hiccupCycles
		}
		if writeMode != "" {
			scenario.Performance.JournalWriteMode = writeMode
		}
		if *journalPipelineDepth > 0 {
			scenario.Performance.JournalPipelineDepth = *journalPipelineDepth
		}
		if *journalBurstGroupSize > 0 {
			scenario.Performance.JournalBurstGroupSize = *journalBurstGroupSize
		}
		if *journalMaxGroupDuration > 0 {
			scenario.Performance.MaxGroupDuration = *journalMaxGroupDuration
		}
		fmt.Printf("running %s family=%s scale=%s ...\n", scenario.ID, scenario.Family, scale)
		result, err := exchangecore.Run(context.Background(), scenario, exchangecore.RunOptions{
			Scale: scale,
			Seed:  *seed,
		})
		if err != nil {
			failed = true
			fmt.Fprintf(os.Stderr, "%s: %v\n", scenario.ID, err)
			continue
		}
		path := filepath.Join(*output, scenario.ID+".json")
		if err := writeJSON(path, result); err != nil {
			failed = true
			fmt.Fprintf(os.Stderr, "%s: %v\n", scenario.ID, err)
			continue
		}
		printResult(result, path)
	}
	if failed {
		os.Exit(1)
	}
	if *memProfile != "" {
		file, err := os.Create(*memProfile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := pprof.WriteHeapProfile(file); err != nil {
			_ = file.Close()
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := file.Close(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func writeJSON(path string, value any) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	encodeErr := encoder.Encode(value)
	closeErr := file.Close()
	if encodeErr != nil {
		return encodeErr
	}
	return closeErr
}

func printResult(result exchangecore.Result, path string) {
	fmt.Printf(
		"  status=%v duration=%s workload=%+v output=%s\n",
		result.Validation.Passed,
		result.Duration,
		result.Workload,
		path,
	)
	if result.Throughput != nil {
		fmt.Printf(
			"  throughput median=%.3f M/s stdev=%.3f min=%.3f max=%.3f\n",
			result.Throughput.MedianMPS,
			result.Throughput.StdevMPS,
			result.Throughput.MinMPS,
			result.Throughput.MaxMPS,
		)
	}
	if result.Latency != nil {
		for _, rate := range result.Latency.Rates {
			fmt.Printf(
				"  latency target=%d/s achieved=%.0f/s p50=%.3fms p99=%.3fms p99.99=%.3fms worst=%.3fms\n",
				rate.TargetTPS,
				rate.AchievedTPS,
				float64(rate.Histogram.P50NS)/1e6,
				float64(rate.Histogram.P99NS)/1e6,
				float64(rate.Histogram.P9999NS)/1e6,
				float64(rate.Histogram.MaxNS)/1e6,
			)
			if rate.Journal != nil && rate.Journal.Records > 0 {
				journal := rate.Journal
				fmt.Printf(
					"  journal batches=%d records=%d records_per_batch=%.1f coalesced=%d\n",
					journal.Batches,
					journal.Records,
					float64(journal.Records)/float64(journal.Batches),
					journal.CoalescedRequests,
				)
				fmt.Printf(
					"  journal sync calls=%d avg=%.3fms max=%.3fms slow_1ms=%d slow_10ms=%d\n",
					journal.SyncCalls,
					durationAverageMS(journal.SyncDurationNS, journal.SyncCalls),
					float64(journal.SyncMaxNS)/1e6,
					journal.SlowSync1ms,
					journal.SlowSync10ms,
				)
				fmt.Printf(
					"  journal queue depth=%d max=%d producer_waits=%d producer_wait_avg=%.3fms\n",
					journal.QueueDepth,
					journal.MaxQueueDepth,
					journal.ProducerWaitCount,
					durationAverageMS(journal.ProducerWaitDurationNS, journal.ProducerWaitCount),
				)
			}
		}
	}
	if result.CommandLatency != nil {
		fmt.Printf(
			"  command latency p50=%.3fus p99=%.3fus p99.99=%.3fus worst=%.3fus\n",
			float64(result.CommandLatency.Overall.P50NS)/1e3,
			float64(result.CommandLatency.Overall.P99NS)/1e3,
			float64(result.CommandLatency.Overall.P9999NS)/1e3,
			float64(result.CommandLatency.Overall.MaxNS)/1e3,
		)
	}
	if result.Hiccups != nil {
		fmt.Printf(
			"  hiccups count=%d worst=%.3fms threshold=%.3fms latency_sample_stride=%d\n",
			result.Hiccups.HiccupCount,
			float64(result.Hiccups.MaxHiccupNS)/1e6,
			float64(result.Hiccups.ThresholdNS)/1e6,
			result.Hiccups.LatencySampleStride,
		)
		operations := make([]string, 0, len(result.Hiccups.ByOperation))
		for operation := range result.Hiccups.ByOperation {
			operations = append(operations, operation)
		}
		sort.Strings(operations)
		for _, operation := range operations {
			metrics := result.Hiccups.ByOperation[operation]
			fmt.Printf(
				"  hiccup operation=%s count=%d frequency=%.3f%% offered=%.1f/s samples=%d p50=%.3fms p99=%.3fms worst=%.3fms\n",
				operation,
				metrics.Count,
				metrics.Frequency*100,
				metrics.OfferedRatePerSec,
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
			fmt.Printf(
				"  persistence iter=%d bytes=%d write=%.3fms load_restore=%.3fms original=%.3fM/s restored=%.3fM/s ratio=%.2f\n",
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
			fmt.Printf(
				"  journaling iter=%d bytes=%d original=%.3fM/s replay=%.3fM/s ratio=%.2f\n",
				iteration.Iteration,
				iteration.JournalBytes,
				iteration.OriginalMPS,
				iteration.ReplayMPS,
				iteration.ReplayRatio,
			)
		}
	}
}

func durationAverageMS(total uint64, count uint64) float64 {
	if count == 0 {
		return 0
	}
	return float64(total) / float64(count) / 1e6
}

func startCPUProfile(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return func() {
		pprof.StopCPUProfile()
		_ = file.Close()
	}, nil
}
