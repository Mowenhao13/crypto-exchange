package exchangecore

import (
	"runtime"
	"runtime/debug"
	"time"
)

type RuntimeSnapshot struct {
	GoVersion     string  `json:"go_version"`
	GOMAXPROCS    int     `json:"gomaxprocs"`
	HeapAlloc     uint64  `json:"heap_alloc"`
	HeapInuse     uint64  `json:"heap_inuse"`
	HeapIdle      uint64  `json:"heap_idle"`
	HeapReleased  uint64  `json:"heap_released"`
	HeapObjects   uint64  `json:"heap_objects"`
	Sys           uint64  `json:"sys"`
	NumGC         uint32  `json:"num_gc"`
	PauseTotalNS  uint64  `json:"pause_total_ns"`
	GCCPUFraction float64 `json:"gc_cpu_fraction"`
}

func captureRuntime() RuntimeSnapshot {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return RuntimeSnapshot{
		GoVersion:     runtime.Version(),
		GOMAXPROCS:    runtime.GOMAXPROCS(0),
		HeapAlloc:     stats.HeapAlloc,
		HeapInuse:     stats.HeapInuse,
		HeapIdle:      stats.HeapIdle,
		HeapReleased:  stats.HeapReleased,
		HeapObjects:   stats.HeapObjects,
		Sys:           stats.Sys,
		NumGC:         stats.NumGC,
		PauseTotalNS:  stats.PauseTotalNs,
		GCCPUFraction: stats.GCCPUFraction,
	}
}

type MemoryReport struct {
	Before RuntimeSnapshot `json:"before"`
	After  RuntimeSnapshot `json:"after"`
}

type ValidationReport struct {
	Passed          bool   `json:"passed"`
	ExpectedHash    uint64 `json:"expected_hash"`
	ObservedHash    uint64 `json:"observed_hash"`
	CommandErrors   int    `json:"command_errors"`
	CrossedBooks    int    `json:"crossed_books"`
	BalanceCheck    string `json:"balance_check"`
	FinalStateCheck string `json:"final_state_check"`
}

type ThroughputIteration struct {
	Iteration      int     `json:"iteration"`
	Commands       int     `json:"commands"`
	DurationNS     int64   `json:"duration_ns"`
	HashDurationNS int64   `json:"hash_duration_ns,omitempty"`
	MillionPerSec  float64 `json:"million_per_sec"`
	StateHash      uint64  `json:"state_hash"`
	NumGC          uint32  `json:"num_gc"`
}

type ThroughputReport struct {
	Iterations []ThroughputIteration `json:"iterations"`
	AverageMPS float64               `json:"average_million_per_sec"`
	MedianMPS  float64               `json:"median_million_per_sec"`
	StdevMPS   float64               `json:"stdev_million_per_sec"`
	MinMPS     float64               `json:"min_million_per_sec"`
	MaxMPS     float64               `json:"max_million_per_sec"`
}

type LatencyRate struct {
	TargetTPS     int               `json:"target_tps"`
	AchievedTPS   float64           `json:"achieved_tps"`
	Warmup        bool              `json:"warmup"`
	DurationNS    int64             `json:"duration_ns"`
	Histogram     HistogramSnapshot `json:"histogram"`
	StateHash     uint64            `json:"state_hash"`
	CommandErrors int               `json:"command_errors"`
	Journal       *JournalMetrics   `json:"journal,omitempty"`
}

type LatencyReport struct {
	Rates []LatencyRate `json:"rates"`
}

type CommandLatencyReport struct {
	Overall     HistogramSnapshot            `json:"overall"`
	ByOperation map[string]HistogramSnapshot `json:"by_operation"`
	TopSlow     []SlowCommand                `json:"top_slow"`
	Iterations  int                          `json:"iterations"`
}

type SlowCommand struct {
	Sequence  uint64 `json:"sequence"`
	Operation string `json:"operation"`
	Symbol    int    `json:"symbol"`
	LatencyNS int64  `json:"latency_ns"`
}

type HiccupReport struct {
	Rate                int                              `json:"rate"`
	ThresholdNS         int64                            `json:"threshold_ns"`
	Cycles              int                              `json:"cycles"`
	HiccupCount         uint64                           `json:"hiccup_count"`
	MaxHiccupNS         int64                            `json:"max_hiccup_ns"`
	SampleHiccupsNS     []int64                          `json:"sample_hiccups_ns"`
	Histogram           HistogramSnapshot                `json:"histogram"`
	LatencySampleStride uint64                           `json:"latency_sample_stride"`
	ByOperation         map[string]HiccupOperationReport `json:"by_operation,omitempty"`
}

type HiccupOperationReport struct {
	Count             uint64            `json:"count"`
	Frequency         float64           `json:"frequency"`
	OfferedRatePerSec float64           `json:"offered_rate_per_sec"`
	Latency           HistogramSnapshot `json:"latency"`
}

type PersistenceIteration struct {
	Iteration             int     `json:"iteration"`
	SnapshotBytes         int64   `json:"snapshot_bytes"`
	WriteDurationNS       int64   `json:"write_duration_ns"`
	LoadDurationNS        int64   `json:"load_duration_ns"`
	RestoreDurationNS     int64   `json:"restore_duration_ns"`
	LoadRestoreDurationNS int64   `json:"load_restore_duration_ns,omitempty"`
	OriginalMPS           float64 `json:"original_million_per_sec"`
	RestoredMPS           float64 `json:"restored_million_per_sec"`
	RestoredRatio         float64 `json:"restored_ratio"`
	StateHash             uint64  `json:"state_hash"`
}

type PersistenceReport struct {
	Iterations []PersistenceIteration `json:"iterations"`
}

type JournalingIteration struct {
	Iteration        int     `json:"iteration"`
	JournalBytes     int64   `json:"journal_bytes"`
	WriteDurationNS  int64   `json:"write_duration_ns"`
	ReplayDurationNS int64   `json:"replay_duration_ns"`
	OriginalMPS      float64 `json:"original_million_per_sec"`
	ReplayMPS        float64 `json:"replay_million_per_sec"`
	ReplayRatio      float64 `json:"replay_ratio"`
	StateHash        uint64  `json:"state_hash"`
}

type JournalingReport struct {
	Iterations []JournalingIteration `json:"iterations"`
}

type Result struct {
	Scenario       Scenario              `json:"scenario"`
	Scale          Scale                 `json:"scale"`
	Workload       WorkloadStats         `json:"workload"`
	StartedAt      time.Time             `json:"started_at"`
	Duration       time.Duration         `json:"duration"`
	Memory         MemoryReport          `json:"memory"`
	Validation     ValidationReport      `json:"validation"`
	Throughput     *ThroughputReport     `json:"throughput,omitempty"`
	Latency        *LatencyReport        `json:"latency,omitempty"`
	CommandLatency *CommandLatencyReport `json:"command_latency,omitempty"`
	Hiccups        *HiccupReport         `json:"hiccups,omitempty"`
	Persistence    *PersistenceReport    `json:"persistence,omitempty"`
	Journaling     *JournalingReport     `json:"journaling,omitempty"`
}

func forceGC() {
	runtime.GC()
	debug.FreeOSMemory()
}
