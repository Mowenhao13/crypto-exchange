package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type orderPool interface {
	Acquire(shard int, id engine.OrderID, userID int64, size engine.QtyLots, bid bool, timestamp int64) *engine.Order
	Release(*engine.Order) bool
}

type heapOrderPool struct{}

func (heapOrderPool) Acquire(
	_ int,
	id engine.OrderID,
	userID int64,
	size engine.QtyLots,
	bid bool,
	timestamp int64,
) *engine.Order {
	return engine.NewOrderWithID(id, userID, size, bid, timestamp)
}

func (heapOrderPool) Release(*engine.Order) bool {
	return true
}

type processStatus struct {
	rssKB int64
	hwmKB int64
}

func main() {
	mode := flag.String("mode", "custom", "pool mode: custom, sync, or raw")
	workers := flag.Int("workers", 64, "number of concurrent worker goroutines")
	iterations := flag.Int("iterations", 1_000, "allocation waves per worker")
	inFlight := flag.Int("in-flight", 1_024, "orders held per worker in each wave")
	gcEvery := flag.Duration("gc-every", 20*time.Millisecond, "forced GC interval; zero disables it")
	sampleEvery := flag.Int("sample-every", 8, "record one latency sample out of N operations")
	cacheCounters := flag.Bool("cache-counters", false, "collect hardware cache events with tezc/goperf")
	cacheEvents := flag.String("cache-events", "cache-misses,L1D-read-miss,LL-read-miss", "comma-separated goperf cache events")
	flag.Parse()

	if *workers < 1 || *iterations < 1 || *inFlight < 1 || *sampleEvery < 1 {
		fmt.Fprintln(os.Stderr, "workers, iterations, in-flight, and sample-every must be positive")
		os.Exit(2)
	}

	pool, err := newPool(*mode, *workers, *inFlight)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if *gcEvery > 0 {
		debug.SetGCPercent(100)
	} else {
		debug.SetGCPercent(-1)
	}
	runtime.GC()

	for shard := 0; shard < *workers; shard++ {
		for i := 0; i < *inFlight; i++ {
			order := pool.Acquire(shard, engine.OrderID(i+1), int64(shard), 1, true, int64(i))
			if order == nil {
				fmt.Fprintln(os.Stderr, "pool exhausted during warmup")
				os.Exit(1)
			}
			pool.Release(order)
		}
	}

	start := make(chan struct{})
	stopGC := make(chan struct{})
	var ready sync.WaitGroup
	var workersWG sync.WaitGroup
	var forcedGCs uint64

	ready.Add(*workers)
	workersWG.Add(*workers)
	latencies := make([][]int64, *workers)
	workerMax := make([]int64, *workers)
	activeOrders := make([][]*engine.Order, *workers)
	for shard := 0; shard < *workers; shard++ {
		latencies[shard] = make([]int64, 0, *iterations**inFlight / *sampleEvery + 1)
		activeOrders[shard] = make([]*engine.Order, 0, *inFlight)
	}

	for shard := 0; shard < *workers; shard++ {
		shard := shard
		active := activeOrders[shard]
		go func() {
			defer workersWG.Done()
			ready.Done()
			<-start

			var id engine.OrderID
			var localMax int64
			for wave := 0; wave < *iterations; wave++ {
				active = active[:0]
				for i := 0; i < *inFlight; i++ {
					id++
					opStart := time.Now()
					order := pool.Acquire(shard, id, int64(shard+1), 1, true, opStart.UnixNano())
					if order == nil {
						panic("pool exhausted")
					}
					elapsed := time.Since(opStart).Nanoseconds()
					active = append(active, order)

					if int(id)%*sampleEvery == 0 {
						latencies[shard] = append(latencies[shard], elapsed)
					}
					if elapsed > localMax {
						localMax = elapsed
					}
				}
				for _, order := range active {
					pool.Release(order)
				}
			}
			workerMax[shard] = localMax
		}()
	}
	ready.Wait()

	gcDone := make(chan struct{})
	if *gcEvery > 0 {
		go func() {
			defer close(gcDone)
			ticker := time.NewTicker(*gcEvery)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					runtime.GC()
					atomic.AddUint64(&forcedGCs, 1)
				case <-stopGC:
					return
				}
			}
		}()
	} else {
		close(gcDone)
	}

	var cacheErr error
	if *cacheCounters {
		cacheErr = startCacheCollection(strings.Split(*cacheEvents, ","))
	}

	var beforeMem runtime.MemStats
	var beforeGC debug.GCStats
	var beforeRusage syscall.Rusage
	runtime.ReadMemStats(&beforeMem)
	debug.ReadGCStats(&beforeGC)
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &beforeRusage); err != nil {
		fmt.Fprintf(os.Stderr, "getrusage before benchmark: %v\n", err)
	}

	began := time.Now()
	close(start)
	workersWG.Wait()
	elapsed := time.Since(began)
	close(stopGC)
	<-gcDone

	var afterMem runtime.MemStats
	var afterGC debug.GCStats
	var afterRusage syscall.Rusage
	runtime.ReadMemStats(&afterMem)
	debug.ReadGCStats(&afterGC)
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &afterRusage); err != nil {
		fmt.Fprintf(os.Stderr, "getrusage after benchmark: %v\n", err)
	}
	status := readProcessStatus()
	if *cacheCounters && cacheErr == nil {
		cacheErr = endCacheCollection()
	}

	samples := make([]int64, 0, *workers**iterations**inFlight / *sampleEvery)
	for _, workerLatencies := range latencies {
		samples = append(samples, workerLatencies...)
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

	maxLatency := int64(0)
	for _, latency := range workerMax {
		if latency > maxLatency {
			maxLatency = latency
		}
	}

	operations := uint64(*workers) * uint64(*iterations) * uint64(*inFlight)
	seconds := elapsed.Seconds()
	allocBytes := afterMem.TotalAlloc - beforeMem.TotalAlloc
	mallocs := afterMem.Mallocs - beforeMem.Mallocs
	frees := afterMem.Frees - beforeMem.Frees
	gcPause := afterGC.PauseTotal - beforeGC.PauseTotal

	fmt.Printf("mode=%s\n", *mode)
	fmt.Printf("workers=%d in_flight_per_worker=%d waves=%d operations=%d sample_size=%d\n",
		*workers, *inFlight, *iterations, operations, len(samples))
	fmt.Printf("elapsed_seconds=%.6f throughput_ops_s=%.2f\n", seconds, float64(operations)/seconds)
	fmt.Printf("runtime_mallocs_per_op=%.6f malloc_delta=%d free_delta=%d\n", float64(mallocs)/float64(operations), mallocs, frees)
	fmt.Printf("allocation_rate_mb_s=%.3f total_alloc_delta_mb=%.3f\n", float64(allocBytes)/seconds/1024/1024, float64(allocBytes)/1024/1024)
	fmt.Printf("p50_us=%.3f p99_us=%.3f p999_us=%.3f max_us=%.3f\n",
		percentileUS(samples, 0.50), percentileUS(samples, 0.99), percentileUS(samples, 0.999), float64(maxLatency)/1000)
	fmt.Printf("forced_gc=%d gc_pause_delta_ms=%.3f gc_cpu_fraction_delta=%.6f\n",
		atomic.LoadUint64(&forcedGCs), float64(gcPause)/float64(time.Millisecond), afterMem.GCCPUFraction-beforeMem.GCCPUFraction)
	fmt.Printf("heap_alloc_before_mb=%.3f heap_alloc_after_mb=%.3f heap_sys_after_mb=%.3f next_gc_mb=%.3f\n",
		float64(beforeMem.HeapAlloc)/1024/1024, float64(afterMem.HeapAlloc)/1024/1024,
		float64(afterMem.HeapSys)/1024/1024, float64(afterMem.NextGC)/1024/1024)
	fmt.Printf("heap_inuse_after_mb=%.3f heap_idle_after_mb=%.3f heap_released_after_mb=%.3f heap_objects_after=%d\n",
		float64(afterMem.HeapInuse)/1024/1024, float64(afterMem.HeapIdle)/1024/1024,
		float64(afterMem.HeapReleased)/1024/1024, afterMem.HeapObjects)
	fmt.Printf("heap_fragmentation_proxy_pct=%.3f\n", heapFragmentationProxy(afterMem))
	fmt.Printf("rss_kb=%d rss_hwm_kb=%d maxrss_kb=%d\n", status.rssKB, status.hwmKB, afterRusage.Maxrss)
	fmt.Printf("minor_page_faults_delta=%d major_page_faults_delta=%d\n",
		afterRusage.Minflt-beforeRusage.Minflt, afterRusage.Majflt-beforeRusage.Majflt)
	fmt.Printf("user_cpu_ms=%.3f sys_cpu_ms=%.3f\n",
		durationMS(afterRusage.Utime)-durationMS(beforeRusage.Utime), durationMS(afterRusage.Stime)-durationMS(beforeRusage.Stime))
	if *cacheCounters {
		if cacheErr != nil {
			fmt.Printf("cache_counters=unavailable error=%q\n", cacheErr)
		} else {
			fmt.Println("cache_counters=collected")
		}
	}
}

func newPool(mode string, workers, inFlight int) (orderPool, error) {
	switch mode {
	case "custom":
		return engine.NewOrderPool(workers*(inFlight+64), workers), nil
	case "sync":
		return engine.NewSyncOrderPool(), nil
	case "raw":
		return heapOrderPool{}, nil
	default:
		return nil, fmt.Errorf("unknown mode %q", mode)
	}
}

func percentileUS(samples []int64, percentile float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	index := int(float64(len(samples)-1) * percentile)
	return float64(samples[index]) / 1000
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
