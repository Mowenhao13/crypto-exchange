package exchangecore

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"
)

type RunOptions struct {
	Scale Scale
	Seed  int64
}

func Run(ctx context.Context, scenario Scenario, options RunOptions) (Result, error) {
	if options.Scale == "" {
		options.Scale = ScaleSmoke
	}
	if options.Seed == 0 {
		options.Seed = 23
	}
	scenario = scenario.WithScale(options.Scale)
	if err := ValidateScenario(scenario); err != nil {
		return Result{}, err
	}
	workload, err := GenerateWorkload(DefaultGeneratorConfig(scenario.Plan, options.Seed))
	if err != nil {
		return Result{}, err
	}

	started := time.Now()
	before := captureRuntime()
	result := Result{
		Scenario:  scenario,
		Scale:     options.Scale,
		Workload:  workload.Stats,
		StartedAt: started,
	}

	switch scenario.Family {
	case FamilyThroughput, FamilyThroughputJournaling, FamilyOrderBookThroughput:
		report, validation, err := runThroughput(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.Throughput = report
		result.Validation = validation
	case FamilyLatency, FamilyLatencyJournaling:
		report, validation, err := runLatency(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.Latency = report
		result.Validation = validation
	case FamilyCommandLatency, FamilyAvalanche:
		report, validation, err := runCommandLatency(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.CommandLatency = report
		result.Validation = validation
	case FamilyHiccup:
		report, validation, err := runHiccups(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.Hiccups = report
		result.Validation = validation
	case FamilyPersistence:
		report, validation, err := runPersistence(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.Persistence = report
		result.Validation = validation
	case FamilyJournaling:
		report, validation, err := runJournaling(ctx, scenario, workload)
		if err != nil {
			return Result{}, err
		}
		result.Journaling = report
		result.Validation = validation
	default:
		return Result{}, fmt.Errorf("benchmark: unsupported family %q", scenario.Family)
	}

	forceGC()
	result.Duration = time.Since(started)
	result.Memory = MemoryReport{Before: before, After: captureRuntime()}
	return result, nil
}

func runThroughput(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*ThroughputReport, ValidationReport, error) {
	iterations := maxInt(1, scenario.Iterations)
	report := &ThroughputReport{Iterations: make([]ThroughputIteration, 0, iterations)}
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "deterministic_snapshot_hash_and_uncrossed_books",
	}
	var expectedHash uint64
	haveExpected := false

	for iteration := 0; iteration < iterations; iteration++ {
		engine, cleanup, err := newPreparedEngine(ctx, scenario, workload, iteration)
		if err != nil {
			return nil, validation, err
		}
		forceGC()
		started := time.Now()
		err = executeInGroupsOnly(
			ctx,
			engine,
			workload.Benchmark,
			scenario.Performance.MessagesInGroupLimit,
		)
		duration := time.Since(started)
		var (
			hash         uint64
			hashDuration time.Duration
		)
		if err == nil {
			hashStarted := time.Now()
			hash, err = engine.Hash()
			hashDuration = time.Since(hashStarted)
		}
		closeErr := closeEngine(engine, cleanup)
		if err != nil {
			return nil, validation, fmt.Errorf("benchmark: throughput iteration %d: %w", iteration, err)
		}
		if closeErr != nil {
			return nil, validation, closeErr
		}
		if !haveExpected {
			expectedHash = hash
			haveExpected = true
		} else if hash != expectedHash {
			return nil, validation, fmt.Errorf(
				"benchmark: non-deterministic state hash iteration=%d got=%d want=%d",
				iteration,
				hash,
				expectedHash,
			)
		}
		mps := float64(len(workload.Benchmark)) / duration.Seconds() / 1_000_000
		runtimeState := captureRuntime()
		report.Iterations = append(report.Iterations, ThroughputIteration{
			Iteration:      iteration,
			Commands:       len(workload.Benchmark),
			DurationNS:     duration.Nanoseconds(),
			HashDurationNS: hashDuration.Nanoseconds(),
			MillionPerSec:  mps,
			StateHash:      hash,
			NumGC:          runtimeState.NumGC,
		})
	}
	summarizeThroughput(report)
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return report, validation, nil
}

func runLatency(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*LatencyReport, ValidationReport, error) {
	report := &LatencyReport{}
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "deterministic_snapshot_hash_and_uncrossed_books",
	}
	var expectedHash uint64
	haveExpected := false

	for cycle := 0; cycle < scenario.WarmupCycles; cycle++ {
		_, err := runScheduledCycle(ctx, scenario, workload, scenario.LatencyWarmupRate, true)
		if err != nil {
			return nil, validation, fmt.Errorf("benchmark: latency warmup %d: %w", cycle, err)
		}
	}

	for rateIndex := 0; rateIndex < scenario.MaxLatencyRates; rateIndex++ {
		target := scenario.LatencyStartRate + rateIndex*scenario.LatencyRateStep
		observation, err := runScheduledCycle(ctx, scenario, workload, target, false)
		if err != nil {
			return nil, validation, fmt.Errorf("benchmark: latency rate %d: %w", target, err)
		}
		if observation.CommandErrors > 0 {
			return nil, validation, fmt.Errorf(
				"benchmark: latency rate %d had %d command errors",
				target,
				observation.CommandErrors,
			)
		}
		if !haveExpected {
			expectedHash = observation.StateHash
			haveExpected = true
		} else if observation.StateHash != expectedHash {
			return nil, validation, fmt.Errorf(
				"benchmark: latency state hash mismatch rate=%d got=%d want=%d",
				target,
				observation.StateHash,
				expectedHash,
			)
		}
		report.Rates = append(report.Rates, observation)
		if observation.Histogram.P50NS >= int64(10*time.Millisecond) {
			break
		}
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return report, validation, nil
}

func runScheduledCycle(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
	targetTPS int,
	warmup bool,
) (LatencyRate, error) {
	if targetTPS < 1 {
		return LatencyRate{}, fmt.Errorf("target tps must be positive")
	}
	engine, cleanup, err := newPreparedEngine(ctx, scenario, workload, targetTPS)
	if err != nil {
		return LatencyRate{}, err
	}
	defer func() {
		_ = closeEngine(engine, cleanup)
	}()

	forceGC()
	commandCount := len(workload.Benchmark)
	histogramShards := make([]*Histogram, len(engine.workers))
	for worker := range histogramShards {
		histogramShards[worker] = NewHistogram()
	}
	completion := newCommandCompletion(commandCount)

	nanosPerCommand := int64(time.Second) / int64(targetTPS)
	planned := time.Now()
	started := planned
	for index, command := range workload.Benchmark {
		waitForLatencyDeadline(
			planned,
			shouldYieldLatencyPacing(scenario.Performance.LatencyPacingYieldEvery, index),
		)
		scheduledNS := planned.UnixNano()
		command.Timestamp = scheduledNS
		histogram := histogramShards[command.Symbol%len(histogramShards)]
		if err := engine.submitMeasuredTracked(
			ctx,
			command,
			scheduledNS,
			histogram,
			completion,
		); err != nil {
			return LatencyRate{}, err
		}
		planned = planned.Add(time.Duration(nanosPerCommand))
	}
	commandErrors := completion.wait()
	elapsed := time.Since(started)
	hash, err := engine.Hash()
	if err != nil {
		return LatencyRate{}, err
	}
	histogram := NewHistogram()
	for _, shard := range histogramShards {
		histogram.Merge(shard)
	}
	journal := engine.JournalMetrics()
	var journalMetrics *JournalMetrics
	if journal.Records > 0 {
		journalMetrics = &journal
	}
	return LatencyRate{
		TargetTPS:     targetTPS,
		AchievedTPS:   float64(commandCount) / elapsed.Seconds(),
		Warmup:        warmup,
		DurationNS:    elapsed.Nanoseconds(),
		Histogram:     histogram.Snapshot(),
		StateHash:     hash,
		CommandErrors: commandErrors,
		Journal:       journalMetrics,
	}, nil
}

func shouldYieldLatencyPacing(interval, index int) bool {
	return interval > 0 && index > 0 && index%interval == 0
}

func waitForLatencyDeadline(planned time.Time, yield bool) {
	yielded := false
	for time.Now().Before(planned) {
		if yield && !yielded {
			runtime.Gosched()
			yielded = true
		}
	}
}

func runCommandLatency(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*CommandLatencyReport, ValidationReport, error) {
	iterations := maxInt(1, scenario.CommandIterations)
	overall := NewHistogram()
	byOperation := make(map[string]*Histogram)
	topSlow := make([]SlowCommand, 0, 100)
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "deterministic_snapshot_hash_and_uncrossed_books",
	}
	var expectedHash uint64
	haveExpected := false

	for iteration := 0; iteration < iterations; iteration++ {
		engine, cleanup, err := newPreparedEngine(ctx, scenario, workload, iteration)
		if err != nil {
			return nil, validation, err
		}
		forceGC()
		for _, command := range workload.Benchmark {
			operation := operationName(command)
			histogram := byOperation[operation]
			if histogram == nil {
				histogram = NewHistogram()
				byOperation[operation] = histogram
			}
			started := time.Now()
			err := engine.SubmitSync(ctx, command)
			latency := time.Since(started).Nanoseconds()
			if err != nil {
				engine.Close()
				cleanup()
				return nil, validation, fmt.Errorf(
					"benchmark: command latency iteration=%d seq=%d: %w",
					iteration,
					command.Seq,
					err,
				)
			}
			overall.RecordNanos(latency)
			histogram.RecordNanos(latency)
			topSlow = insertSlowCommand(topSlow, SlowCommand{
				Sequence:  command.Seq,
				Operation: operation,
				Symbol:    command.Symbol,
				LatencyNS: latency,
			})
		}
		hash, err := engine.Hash()
		closeErr := closeEngine(engine, cleanup)
		if err != nil {
			return nil, validation, err
		}
		if closeErr != nil {
			return nil, validation, closeErr
		}
		if !haveExpected {
			expectedHash = hash
			haveExpected = true
		} else if hash != expectedHash {
			return nil, validation, fmt.Errorf(
				"benchmark: command latency state mismatch iteration=%d got=%d want=%d",
				iteration,
				hash,
				expectedHash,
			)
		}
	}

	byOperationSnapshot := make(map[string]HistogramSnapshot, len(byOperation))
	for operation, histogram := range byOperation {
		byOperationSnapshot[operation] = histogram.Snapshot()
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	return &CommandLatencyReport{
		Overall:     overall.Snapshot(),
		ByOperation: byOperationSnapshot,
		TopSlow:     topSlow,
		Iterations:  iterations,
	}, validation, nil
}

type hiccupSink struct {
	mu         sync.Mutex
	histogram  *Histogram
	operations *commandOperationMetrics
	threshold  int64
	count      uint64
	max        int64
	samples    []int64
}

func (s *hiccupSink) RecordNanos(nanos int64) {
	s.histogram.RecordNanos(nanos)
	if s.operations != nil {
		s.operations.recordCompletion(nanos)
	}
	if nanos <= s.threshold {
		return
	}
	s.mu.Lock()
	s.count++
	if nanos > s.max {
		s.max = nanos
	}
	if len(s.samples) < 128 {
		s.samples = append(s.samples, nanos)
	}
	s.mu.Unlock()
}

func runHiccups(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
) (*HiccupReport, ValidationReport, error) {
	if scenario.Performance.MatchingEngines != 1 {
		return nil, ValidationReport{}, fmt.Errorf(
			"benchmark: hiccup command metrics require one matching engine, got %d",
			scenario.Performance.MatchingEngines,
		)
	}
	sink := &hiccupSink{
		histogram:  NewHistogram(),
		operations: newCommandOperationMetrics(workload.Benchmark, scenario.HiccupCycles),
		threshold:  scenario.HiccupThreshold.Nanoseconds(),
	}
	validation := ValidationReport{
		BalanceCheck:    "not_available_in_standalone_matching_core",
		FinalStateCheck: "deterministic_snapshot_hash_and_uncrossed_books",
	}
	var expectedHash uint64
	haveExpected := false

	for cycle := 0; cycle < scenario.WarmupCycles; cycle++ {
		warmupSink := &hiccupSink{
			histogram: NewHistogram(),
			threshold: scenario.HiccupThreshold.Nanoseconds(),
		}
		if _, err := runScheduleWithSink(
			ctx,
			scenario,
			workload,
			scenario.HiccupRate,
			warmupSink,
			true,
		); err != nil {
			return nil, validation, err
		}
	}
	for cycle := 0; cycle < scenario.HiccupCycles; cycle++ {
		observation, err := runScheduleWithSink(ctx, scenario, workload, scenario.HiccupRate, sink, false)
		if err != nil {
			return nil, validation, err
		}
		if observation.CommandErrors > 0 {
			return nil, validation, fmt.Errorf(
				"benchmark: hiccup cycle %d had %d command errors",
				cycle,
				observation.CommandErrors,
			)
		}
		if !haveExpected {
			expectedHash = observation.StateHash
			haveExpected = true
		} else if observation.StateHash != expectedHash {
			return nil, validation, fmt.Errorf("benchmark: hiccup state hash mismatch")
		}
	}
	validation.Passed = true
	validation.ExpectedHash = expectedHash
	validation.ObservedHash = expectedHash
	histogram := sink.histogram.Snapshot()
	return &HiccupReport{
		Rate:                scenario.HiccupRate,
		ThresholdNS:         sink.threshold,
		Cycles:              scenario.HiccupCycles,
		HiccupCount:         sink.count,
		MaxHiccupNS:         sink.max,
		SampleHiccupsNS:     sink.samples,
		Histogram:           histogram,
		LatencySampleStride: commandOperationLatencySampleStride,
		ByOperation:         sink.operations.snapshot(scenario.HiccupRate),
	}, validation, nil
}

func runScheduleWithSink(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
	targetTPS int,
	sink LatencySink,
	warmup bool,
) (LatencyRate, error) {
	engine, cleanup, err := newPreparedEngine(ctx, scenario, workload, targetTPS)
	if err != nil {
		return LatencyRate{}, err
	}
	defer cleanup()
	defer engine.Close()

	forceGC()
	commandCount := len(workload.Benchmark)
	completion := newCommandCompletion(commandCount)

	nanosPerCommand := int64(time.Second) / int64(targetTPS)
	planned := time.Now()
	started := planned
	for index, command := range workload.Benchmark {
		waitForLatencyDeadline(
			planned,
			shouldYieldLatencyPacing(scenario.Performance.LatencyPacingYieldEvery, index),
		)
		scheduledNS := planned.UnixNano()
		command.Timestamp = scheduledNS
		if err := engine.submitMeasuredTracked(ctx, command, scheduledNS, sink, completion); err != nil {
			return LatencyRate{}, err
		}
		planned = planned.Add(time.Duration(nanosPerCommand))
	}
	commandErrors := completion.wait()
	elapsed := time.Since(started)
	hash, err := engine.Hash()
	if err != nil {
		return LatencyRate{}, err
	}
	journal := engine.JournalMetrics()
	var journalMetrics *JournalMetrics
	if journal.Records > 0 {
		journalMetrics = &journal
	}
	return LatencyRate{
		TargetTPS:     targetTPS,
		AchievedTPS:   float64(commandCount) / elapsed.Seconds(),
		Warmup:        warmup,
		DurationNS:    elapsed.Nanoseconds(),
		StateHash:     hash,
		CommandErrors: commandErrors,
		Journal:       journalMetrics,
	}, nil
}

func newPreparedEngine(
	ctx context.Context,
	scenario Scenario,
	workload Workload,
	nonce int,
) (*Engine, func(), error) {
	var (
		journalRoot string
		cleanup     = func() {}
	)
	if scenario.Plan.Journaling {
		root, err := os.MkdirTemp("", fmt.Sprintf("exchangecore-%s-*", scenario.ID))
		if err != nil {
			return nil, cleanup, err
		}
		journalRoot = root
		cleanup = func() {
			_ = os.RemoveAll(root)
		}
	}
	engine, err := NewEngine(scenario.Plan, EngineOptions{
		MatchingEngines:           scenario.Performance.MatchingEngines,
		RingBufferSize:            scenario.Performance.RingBufferSize,
		GroupCommitSize:           scenario.Performance.MessagesInGroupLimit,
		Journaling:                scenario.Plan.Journaling,
		JournalRoot:               journalRoot,
		JournalWriteMode:          configuredJournalWriteMode(scenario),
		JournalPipelineDepth:      scenario.Performance.JournalPipelineDepth,
		JournalBurstGroupSize:     scenario.Performance.JournalBurstGroupSize,
		MaxGroupDuration:          scenario.Performance.MaxGroupDuration,
		WorkerIdleSpinLimit:       scenario.Performance.WorkerIdleSpinLimit,
		OrderPoolCapacityBySymbol: recommendedOrderPoolCapacities(workload),
	})
	if err != nil {
		cleanup()
		return nil, cleanup, err
	}
	if len(workload.Fill) > 0 {
		if _, err := engine.ExecuteBatch(ctx, workload.Fill); err != nil {
			engine.Close()
			cleanup()
			return nil, cleanup, fmt.Errorf("benchmark: prefill: %w", err)
		}
	}
	return engine, cleanup, nil
}

func closeEngine(engine *Engine, cleanup func()) error {
	engine.Close()
	cleanup()
	return nil
}

func executeInGroupsOnly(
	ctx context.Context,
	engine *Engine,
	commands []Command,
	groupSize int,
) error {
	if engine.options.Journaling {
		return engine.ExecuteJournaled(ctx, commands, groupSize)
	}
	if groupSize < 1 {
		groupSize = len(commands)
	}
	for start := 0; start < len(commands); start += groupSize {
		end := start + groupSize
		if end > len(commands) {
			end = len(commands)
		}
		if err := engine.ExecuteOnly(ctx, commands[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func executeInGroups(
	ctx context.Context,
	engine *Engine,
	commands []Command,
	groupSize int,
) (uint64, error) {
	if err := executeInGroupsOnly(ctx, engine, commands, groupSize); err != nil {
		return 0, err
	}
	return engine.Hash()
}

func summarizeThroughput(report *ThroughputReport) {
	if len(report.Iterations) == 0 {
		return
	}
	values := make([]float64, len(report.Iterations))
	var sum float64
	for i, iteration := range report.Iterations {
		values[i] = iteration.MillionPerSec
		sum += iteration.MillionPerSec
	}
	sort.Float64s(values)
	report.AverageMPS = sum / float64(len(values))
	if len(values)%2 == 0 {
		report.MedianMPS = (values[len(values)/2-1] + values[len(values)/2]) / 2
	} else {
		report.MedianMPS = values[len(values)/2]
	}
	report.MinMPS = values[0]
	report.MaxMPS = values[len(values)-1]
	var variance float64
	for _, value := range values {
		delta := value - report.AverageMPS
		variance += delta * delta
	}
	report.StdevMPS = math.Sqrt(variance / float64(len(values)))
}

func operationName(command Command) string {
	if command.Kind != CommandPlace {
		return command.Kind.String()
	}
	switch command.OrderType {
	case BenchmarkGTC:
		return "place_GTC"
	case BenchmarkIOC:
		return "place_IOC"
	case BenchmarkFOKBudget:
		return "place_FOK_BUDGET"
	default:
		return "place_UNKNOWN"
	}
}

func insertSlowCommand(records []SlowCommand, candidate SlowCommand) []SlowCommand {
	if len(records) < 100 {
		records = append(records, candidate)
		sort.Slice(records, func(i, j int) bool {
			return records[i].LatencyNS > records[j].LatencyNS
		})
		return records
	}
	if candidate.LatencyNS <= records[len(records)-1].LatencyNS {
		return records
	}
	records[len(records)-1] = candidate
	sort.Slice(records, func(i, j int) bool {
		return records[i].LatencyNS > records[j].LatencyNS
	})
	return records
}
