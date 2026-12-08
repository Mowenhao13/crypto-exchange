package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
)

type loadResult struct {
	latencies         []int64
	elapsed           time.Duration
	goroutinesAtStart int
	workerCount       int
	errors            uint64
	rejected          uint64
	firstError        string
	forcedGCs         uint64
	sequencerStats    *sequencer.Stats
	activeOrders      int
	priceLevels       int
	poolCapacity      int
	rejectedFlags     []bool
	failedFlags       []bool
}

type snapshot struct {
	mem        runtime.MemStats
	gc         debug.GCStats
	rusage     syscall.Rusage
	process    processStatus
	capturedAt time.Time
}

type processStatus struct {
	rssKB int64
	hwmKB int64
}

func main() {
	mode := flag.String("mode", "sequencer", "load mode: sequencer or channel")
	requests := flag.Int("requests", 100_000, "number of one-shot request goroutines")
	markets := flag.Int("markets", 2, "number of markets; sequencer mode only")
	maxBatch := flag.Int("max-batch", 4096, "soft maximum records per WAL append")
	collectBatch := flag.Int("collect-batch", 4096, "maximum requests collected per ordering batch")
	maxBatchBytes := flag.Int64("max-batch-bytes", 128<<10, "soft maximum encoded bytes per WAL append")
	maxInFlight := flag.Int("max-in-flight", 10000, "maximum admitted requests awaiting completion")
	requestQueueDepth := flag.Int("request-queue-depth", 8192, "bounded ingress request queue capacity")
	queueDepth := flag.Int("queue-depth", 64, "number of ordered batches buffered before WAL")
	concurrency := flag.Int("concurrency", 0, "bounded submit workers; 0 uses one goroutine per request")
	maxDelay := flag.Duration("max-delay", time.Millisecond, "sequencer max collection delay")
	commitDelay := flag.Duration("commit-delay", time.Millisecond, "WAL batch coalescing delay")
	maxProcs := flag.Int("gomaxprocs", runtime.GOMAXPROCS(0), "runtime GOMAXPROCS")
	gcPercent := flag.Int("gc-percent", 100, "GOGC value; -1 disables automatic GC")
	gcEvery := flag.Duration("gc-every", 0, "forced runtime.GC interval; zero disables forced GC")
	timeout := flag.Duration("timeout", 10*time.Minute, "whole workload timeout")
	cpuProfile := flag.String("cpuprofile", "", "write CPU profile")
	memProfile := flag.String("memprofile", "", "write heap profile after workload")
	walDir := flag.String("wal-dir", "", "WAL directory; defaults to a temporary directory")
	flag.Parse()

	if *mode != "sequencer" && *mode != "channel" {
		fmt.Fprintln(os.Stderr, "mode must be sequencer or channel")
		os.Exit(2)
	}
	if *requests < 1 || *maxBatch < 1 || *collectBatch < 1 || *maxBatchBytes < 1 || *maxInFlight < 1 || *requestQueueDepth < 1 || *queueDepth < 1 || *markets < 1 || *maxProcs < 1 || *concurrency < 0 ||
		*maxDelay <= 0 || *commitDelay <= 0 || *gcPercent < -1 || *gcEvery < 0 || *timeout <= 0 {
		fmt.Fprintln(os.Stderr, "requests, markets, max-batch, collect-batch, max-batch-bytes, max-in-flight, request-queue-depth, queue-depth, gomaxprocs, max-delay, commit-delay, and timeout must be positive; concurrency and gc-percent must be >= 0 and >= -1 respectively")
		os.Exit(2)
	}

	runtime.GOMAXPROCS(*maxProcs)
	debug.SetGCPercent(*gcPercent)

	stopCPU, err := startCPUProfile(*cpuProfile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer stopCPU()

	dir := *walDir
	if dir == "" {
		dir, err = os.MkdirTemp("", "sequencerbench-*")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer os.RemoveAll(dir)
	}

	fmt.Printf("mode=%s requests=%d markets=%d gomaxprocs=%d gc_percent=%d gc_every=%s\n",
		*mode, *requests, *markets, *maxProcs, *gcPercent, *gcEvery)
	fmt.Printf("max_batch=%d collect_batch=%d max_batch_bytes=%d max_in_flight=%d request_queue_depth=%d queue_depth=%d concurrency=%d max_delay=%s commit_delay=%s\n",
		*maxBatch, *collectBatch, *maxBatchBytes, *maxInFlight, *requestQueueDepth, *queueDepth, *concurrency, *maxDelay, *commitDelay)
	fmt.Printf("go_version=%s\n", runtime.Version())

	before := readSnapshot()
	var result loadResult
	switch *mode {
	case "sequencer":
		result = runSequencerLoad(
			*requests,
			*markets,
			*maxBatch,
			*collectBatch,
			*maxBatchBytes,
			*maxInFlight,
			*requestQueueDepth,
			*queueDepth,
			*concurrency,
			*maxDelay,
			*commitDelay,
			*gcEvery,
			*timeout,
			dir,
		)
	case "channel":
		result = runChannelLoad(*requests, *maxBatch*2, *concurrency, *gcEvery, *timeout)
	}
	after := readSnapshot()

	runtime.GC()
	afterGC := readSnapshot()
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

	printResults(result, before, after, afterGC)
	if result.errors != 0 {
		os.Exit(1)
	}
}

func runSequencerLoad(
	requests int,
	markets int,
	maxBatch int,
	collectBatch int,
	maxBatchBytes int64,
	maxInFlight int,
	requestQueueDepth int,
	queueDepth int,
	concurrency int,
	maxDelay time.Duration,
	commitDelay time.Duration,
	gcEvery time.Duration,
	timeout time.Duration,
	walDir string,
) loadResult {
	journal, err := command.Open(walDir, wal.Options{MaxSegmentBytes: 256 << 20})
	if err != nil {
		fatal(err)
	}
	books := make(map[string]*engine.Orderbook, markets)
	marketNames := make([]string, markets)
	poolCapacity := (requests+markets-1)/markets + maxInFlight
	for i := 0; i < markets; i++ {
		name := fmt.Sprintf("MARKET-%d", i)
		marketNames[i] = name
		books[name] = engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			KeepTrades:        true,
			OrderPoolCapacity: poolCapacity,
		})
	}
	seq, err := sequencer.New(journal, books, sequencer.Options{
		MaxBatch:          maxBatch,
		CollectBatch:      collectBatch,
		MaxBatchBytes:     maxBatchBytes,
		MaxDelay:          maxDelay,
		CommitDelay:       commitDelay,
		RequestQueueDepth: requestQueueDepth,
		QueueDepth:        queueDepth,
		MaxInFlight:       maxInFlight,
	})
	if err != nil {
		fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	result := runLoad(requests, concurrency, gcEvery, func(i int) error {
		cmd := command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    marketNames[i%markets],
			OrderID:   engine.OrderID(i + 1),
			UserID:    int64(i%1024 + 1),
			Size:      1,
			Price:     engine.PriceTicks(10_000 + i%100),
			Bid:       true,
			Timestamp: 0,
		}
		_, err := seq.Submit(ctx, cmd)
		return err
	})
	stats := seq.Stats()
	result.sequencerStats = &stats
	result.poolCapacity = poolCapacity
	for _, book := range books {
		result.activeOrders += book.ActiveOrderCount()
		result.priceLevels += book.AskLevelCount() + book.BidLevelCount()
	}
	if err := seq.Close(); err != nil {
		fatal(err)
	}
	return result
}

func runChannelLoad(requests int, capacity int, concurrency int, gcEvery time.Duration, timeout time.Duration) loadResult {
	requestsCh := make(chan chan struct{}, capacity)
	consumerDone := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	go func() {
		defer close(consumerDone)
		for response := range requestsCh {
			response <- struct{}{}
		}
	}()

	result := runLoad(requests, concurrency, gcEvery, func(int) error {
		response := make(chan struct{}, 1)
		select {
		case requestsCh <- response:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-response:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	close(requestsCh)
	<-consumerDone
	return result
}

func runLoad(requests int, concurrency int, gcEvery time.Duration, submit func(int) error) loadResult {
	result := loadResult{
		latencies:     make([]int64, requests),
		rejectedFlags: make([]bool, requests),
		failedFlags:   make([]bool, requests),
	}
	workerCount := concurrency
	if workerCount <= 0 || workerCount > requests {
		workerCount = requests
	}
	result.workerCount = workerCount
	start := make(chan struct{})
	var ready sync.WaitGroup
	var workers sync.WaitGroup
	var firstErrorMu sync.Mutex
	var next int64
	var processed int64

	const workBatch = 64
	ready.Add(workerCount)
	workers.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer workers.Done()
			ready.Done()
			<-start
			for {
				base := int(atomic.AddInt64(&next, workBatch) - workBatch)
				if base >= requests {
					return
				}
				end := base + workBatch
				if end > requests {
					end = requests
				}
				for i := base; i < end; i++ {
					startedAt := time.Now()
					err := submit(i)
					result.latencies[i] = time.Since(startedAt).Nanoseconds()
					if err == nil {
						continue
					}
					if errors.Is(err, sequencer.ErrOverloaded) {
						atomic.AddUint64(&result.rejected, 1)
						result.rejectedFlags[i] = true
						continue
					}
					result.failedFlags[i] = true
					atomic.AddUint64(&result.errors, 1)
					firstErrorMu.Lock()
					if result.firstError == "" {
						result.firstError = err.Error()
					}
					firstErrorMu.Unlock()
				}
				atomic.AddInt64(&processed, int64(end-base))
			}
		}()
	}
	ready.Wait()
	result.goroutinesAtStart = runtime.NumGoroutine()

	stopGC := make(chan struct{})
	gcDone := make(chan struct{})
	if gcEvery > 0 {
		go func() {
			defer close(gcDone)
			ticker := time.NewTicker(gcEvery)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					runtime.GC()
					atomic.AddUint64(&result.forcedGCs, 1)
				case <-stopGC:
					return
				}
			}
		}()
	} else {
		close(gcDone)
	}
	progressDone := make(chan struct{})
	go func() {
		defer close(progressDone)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				fmt.Fprintf(os.Stderr, "progress=%d/%d\n", atomic.LoadInt64(&processed), requests)
			case <-stopGC:
				return
			}
		}
	}()

	startedAt := time.Now()
	close(start)
	workers.Wait()
	close(stopGC)
	<-gcDone
	<-progressDone
	result.elapsed = time.Since(startedAt)
	return result
}

func printResults(result loadResult, before, after, afterGC snapshot) {
	successLatencies := make([]int64, 0, len(result.latencies))
	rejectedLatencies := make([]int64, 0, int(result.rejected))
	for i, latency := range result.latencies {
		switch {
		case result.rejectedFlags[i]:
			rejectedLatencies = append(rejectedLatencies, latency)
		case result.failedFlags[i]:
		default:
			successLatencies = append(successLatencies, latency)
		}
	}
	sort.Slice(successLatencies, func(i, j int) bool { return successLatencies[i] < successLatencies[j] })
	sort.Slice(rejectedLatencies, func(i, j int) bool { return rejectedLatencies[i] < rejectedLatencies[j] })

	seconds := result.elapsed.Seconds()
	ops := len(result.latencies)
	completed := len(successLatencies)
	allocs := after.mem.Mallocs - before.mem.Mallocs
	allocBytes := after.mem.TotalAlloc - before.mem.TotalAlloc
	gcCount := after.gc.NumGC - before.gc.NumGC
	gcPause := after.gc.PauseTotal - before.gc.PauseTotal
	gcPauseMax := maxRecentPause(after.gc, before.capturedAt)
	userCPU := durationMS(after.rusage.Utime) - durationMS(before.rusage.Utime)
	sysCPU := durationMS(after.rusage.Stime) - durationMS(before.rusage.Stime)

	fmt.Printf("completed=%d rejected_overload=%d errors=%d first_error=%q\n",
		completed, result.rejected, result.errors, result.firstError)
	fmt.Printf("elapsed_seconds=%.6f throughput_completed_s=%.2f throughput_total_s=%.2f\n",
		seconds, float64(completed)/seconds, float64(ops)/seconds)
	fmt.Printf("workers=%d goroutines_at_start=%d\n", result.workerCount, result.goroutinesAtStart)
	printLatency("latency", successLatencies)
	if len(rejectedLatencies) > 0 {
		printLatency("reject_latency", rejectedLatencies)
	}
	fmt.Printf("gc_count=%d forced_gc=%d gc_pause_total_ms=%.3f gc_pause_max_ms=%.3f\n",
		gcCount, result.forcedGCs,
		float64(gcPause)/float64(time.Millisecond),
		float64(gcPauseMax)/float64(time.Millisecond))
	fmt.Printf("total_alloc_delta_mb=%.3f alloc_per_request_b=%.2f mallocs_delta=%d malloc_per_request=%.3f\n",
		float64(allocBytes)/1024/1024,
		float64(allocBytes)/float64(ops),
		allocs,
		float64(allocs)/float64(ops))
	fmt.Printf("heap_alloc_before_mb=%.3f heap_alloc_after_mb=%.3f heap_alloc_post_gc_mb=%.3f\n",
		float64(before.mem.HeapAlloc)/1024/1024,
		float64(after.mem.HeapAlloc)/1024/1024,
		float64(afterGC.mem.HeapAlloc)/1024/1024)
	fmt.Printf("heap_inuse_post_gc_mb=%.3f heap_sys_post_gc_mb=%.3f heap_idle_post_gc_mb=%.3f heap_released_post_gc_mb=%.3f heap_objects_post_gc=%d\n",
		float64(afterGC.mem.HeapInuse)/1024/1024,
		float64(afterGC.mem.HeapSys)/1024/1024,
		float64(afterGC.mem.HeapIdle)/1024/1024,
		float64(afterGC.mem.HeapReleased)/1024/1024,
		afterGC.mem.HeapObjects)
	fmt.Printf("heap_fragmentation_proxy_pct=%.3f\n", heapFragmentationProxy(afterGC.mem))
	fmt.Printf("rss_after_kb=%d rss_hwm_kb=%d maxrss_kb=%d\n",
		after.process.rssKB, after.process.hwmKB, after.rusage.Maxrss)
	fmt.Printf("minor_page_faults_delta=%d major_page_faults_delta=%d\n",
		after.rusage.Minflt-before.rusage.Minflt,
		after.rusage.Majflt-before.rusage.Majflt)
	fmt.Printf("user_cpu_ms=%.3f sys_cpu_ms=%.3f cpu_cores_used=%.3f\n",
		userCPU, sysCPU, (userCPU+sysCPU)/(seconds*1000))
	if result.sequencerStats != nil {
		stats := result.sequencerStats
		fmt.Printf("sequencer_accepted=%d sequencer_sequenced=%d sequencer_rejected_overload=%d sequencer_in_flight=%d\n",
			stats.Accepted, stats.Sequenced, stats.RejectedOverload, stats.InFlight)
		fmt.Printf("sequencer_rejected_in_flight=%d sequencer_rejected_ingress_full=%d\n",
			stats.RejectedInFlight, stats.RejectedIngressFull)
		fmt.Printf("sequencer_wal_batches=%d sequencer_wal_records=%d sequencer_max_batch=%d sequencer_max_batch_bytes=%d\n",
			stats.WALBatches, stats.WALRecords, stats.MaxObservedBatch, stats.MaxObservedBatchBytes)
		fmt.Printf("sequencer_ingress_queue=%d sequencer_ordering_queue=%d\n",
			stats.IngressQueueSize, stats.OrderingQueueSize)
		fmt.Printf("active_orders=%d price_levels=%d pool_capacity_per_market=%d\n",
			result.activeOrders, result.priceLevels, result.poolCapacity)
	}
}

func readSnapshot() snapshot {
	now := time.Now()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	var gc debug.GCStats
	gc.PauseQuantiles = make([]time.Duration, 5)
	debug.ReadGCStats(&gc)
	var rusage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &rusage); err != nil {
		fatal(err)
	}
	return snapshot{
		mem:        mem,
		gc:         gc,
		rusage:     rusage,
		process:    readProcessStatus(),
		capturedAt: now,
	}
}

func maxRecentPause(stats debug.GCStats, after time.Time) time.Duration {
	var maxPause time.Duration
	for i, endedAt := range stats.PauseEnd {
		if endedAt.Before(after) || i >= len(stats.Pause) {
			continue
		}
		if stats.Pause[i] > maxPause {
			maxPause = stats.Pause[i]
		}
	}
	return maxPause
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
		if err := file.Close(); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}, nil
}

func percentileUS(samples []int64, percentile float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	index := int(float64(len(samples)-1) * percentile)
	return float64(samples[index]) / 1000
}

func printLatency(prefix string, samples []int64) {
	if len(samples) == 0 {
		fmt.Printf("%s_count=0\n", prefix)
		return
	}
	fmt.Printf("%s_count=%d %s_p50_us=%.3f %s_p90_us=%.3f %s_p99_us=%.3f %s_p999_us=%.3f %s_p9999_us=%.3f %s_max_us=%.3f\n",
		prefix,
		len(samples),
		prefix, percentileUS(samples, 0.50),
		prefix, percentileUS(samples, 0.90),
		prefix, percentileUS(samples, 0.99),
		prefix, percentileUS(samples, 0.999),
		prefix, percentileUS(samples, 0.9999),
		prefix, float64(samples[len(samples)-1])/1000,
	)
}

func durationMS(duration syscall.Timeval) float64 {
	return float64(duration.Sec)*1000 + float64(duration.Usec)/1000
}

func heapFragmentationProxy(mem runtime.MemStats) float64 {
	if mem.HeapInuse == 0 {
		return 0
	}
	return float64(mem.HeapInuse-mem.HeapAlloc) / float64(mem.HeapInuse) * 100
}

func readProcessStatus() processStatus {
	file, err := os.Open("/proc/self/status")
	if err != nil {
		return processStatus{}
	}
	defer file.Close()

	var status processStatus
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "VmRSS:":
			status.rssKB, _ = strconv.ParseInt(fields[1], 10, 64)
		case "VmHWM:":
			status.hwmKB, _ = strconv.ParseInt(fields[1], 10, 64)
		}
	}
	return status
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
