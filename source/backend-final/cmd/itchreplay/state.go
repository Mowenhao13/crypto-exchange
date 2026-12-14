package main

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type replayPoolStats struct {
	Workers    int64
	Idle       int64
	Queued     int64
	Pending    int64
	Capacity   int64
	QueueDepth int64
	Dedicated  bool
}

type runState struct {
	started time.Time

	ready          atomic.Bool
	messages       atomic.Uint64
	relevant       atomic.Uint64
	commands       atomic.Uint64
	attempts       atomic.Uint64
	overloads      atomic.Uint64
	batches        atomic.Uint64
	placements     atomic.Uint64
	executions     atomic.Uint64
	cancels        atomic.Uint64
	activeCancels  atomic.Uint64
	passiveCancels atomic.Uint64
	cleanupCancels atomic.Uint64
	replaces       atomic.Uint64
	skipped        atomic.Uint64
	errors         atomic.Uint64
	sourceLoops    atomic.Uint64
	liveOrders     atomic.Int64
	plannedLive    atomic.Int64
	queueDepth     atomic.Int64
	lastStock      atomic.Value
	poolStats      atomic.Value
	commandRate    atomic.Uint64

	errorLogMu   sync.Mutex
	errorLogSeen map[string]time.Time
	errorLogs    uint64

	latencyMu sync.Mutex
	latencies []time.Duration
	latencyAt int
}

func (s *runState) setPoolStatsSource(source func() replayPoolStats) {
	if source != nil {
		s.poolStats.Store(source)
	}
}

func (s *runState) replayPoolStats() replayPoolStats {
	source, _ := s.poolStats.Load().(func() replayPoolStats)
	if source == nil {
		return replayPoolStats{}
	}
	return source()
}

func newRunState() *runState {
	state := &runState{
		started:      time.Now().UTC(),
		errorLogSeen: make(map[string]time.Time),
		latencies:    make([]time.Duration, 8192),
	}
	state.lastStock.Store("")
	return state
}

func (s *runState) setCommandRate(value float64) {
	s.commandRate.Store(math.Float64bits(value))
}

func (s *runState) currentCommandRate() float64 {
	return math.Float64frombits(s.commandRate.Load())
}

func (s *runState) averageCommandRate() float64 {
	return ratePerSecond(s.commands.Load(), time.Since(s.started).Seconds())
}

func (s *runState) tryReserveLive(want, maxGlobal int) int {
	if want <= 0 || maxGlobal <= 0 {
		return 0
	}
	for {
		current := s.plannedLive.Load()
		avail := int64(maxGlobal) - current
		if avail <= 0 {
			return 0
		}
		grant := min(int64(want), avail)
		if s.plannedLive.CompareAndSwap(current, current+grant) {
			return int(grant)
		}
	}
}

func (s *runState) releaseLive(count int) {
	if count <= 0 {
		return
	}
	s.plannedLive.Add(-int64(count))
}

func (s *runState) activeCancelRate() float64 {
	return ratePerSecond(s.activeCancels.Load(), time.Since(s.started).Seconds())
}

func (s *runState) passiveCancelRate() float64 {
	return ratePerSecond(s.passiveCancels.Load(), time.Since(s.started).Seconds())
}

func (s *runState) shouldLogError(class string, now time.Time) bool {
	s.errorLogMu.Lock()
	defer s.errorLogMu.Unlock()
	if s.errorLogs < 20 {
		s.errorLogs++
		return true
	}
	if last, ok := s.errorLogSeen[class]; ok && now.Sub(last) < 5*time.Second {
		return false
	}
	s.errorLogSeen[class] = now
	s.errorLogs++
	return true
}

func (s *runState) recordLatency(value time.Duration) {
	s.latencyMu.Lock()
	s.latencies[s.latencyAt] = value
	s.latencyAt = (s.latencyAt + 1) % len(s.latencies)
	s.latencyMu.Unlock()
}

func (s *runState) latencySnapshot() (p50, p99, max time.Duration) {
	s.latencyMu.Lock()
	values := make([]time.Duration, 0, len(s.latencies))
	for _, value := range s.latencies {
		if value > 0 {
			values = append(values, value)
		}
	}
	s.latencyMu.Unlock()
	if len(values) == 0 {
		return 0, 0, 0
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	p50 = values[len(values)*50/100]
	p99 = values[min(len(values)-1, len(values)*99/100)]
	max = values[len(values)-1]
	return p50, p99, max
}

func ratePerSecond(count uint64, elapsedSeconds float64) float64 {
	if elapsedSeconds <= 0 {
		return 0
	}
	return float64(count) / elapsedSeconds
}

type statusSnapshot struct {
	Timestamp          string  `json:"timestamp"`
	ElapsedSec         float64 `json:"elapsed_seconds"`
	Messages           uint64  `json:"messages"`
	Relevant           uint64  `json:"relevant_messages"`
	Commands           uint64  `json:"commands"`
	Attempts           uint64  `json:"command_attempts"`
	Overloads          uint64  `json:"overload_retries"`
	Batches            uint64  `json:"batches"`
	Placements         uint64  `json:"placements"`
	Executions         uint64  `json:"executions"`
	Cancels            uint64  `json:"cancels"`
	ActiveCancels      uint64  `json:"active_cancels"`
	PassiveCancels     uint64  `json:"passive_cancels"`
	CleanupCancels     uint64  `json:"cleanup_cancels"`
	ActiveCancelRate   float64 `json:"active_cancel_rate"`
	PassiveCancelRate  float64 `json:"passive_cancel_rate"`
	Replaces           uint64  `json:"replaces"`
	Skipped            uint64  `json:"skipped"`
	Errors             uint64  `json:"errors"`
	SourceLoops        uint64  `json:"source_loops"`
	LiveOrders         int64   `json:"live_orders"`
	QueueDepth         int64   `json:"queue_depth"`
	PoolWorkers        int64   `json:"pool_workers"`
	PoolIdle           int64   `json:"pool_idle_workers"`
	PoolQueued         int64   `json:"pool_queued_tasks"`
	PoolPending        int64   `json:"pool_pending_tasks"`
	PoolCapacity       int64   `json:"pool_capacity"`
	LastStock          string  `json:"last_stock"`
	CommandRate        float64 `json:"command_rate"`
	AverageCommandRate float64 `json:"average_command_rate"`
	P50MS              float64 `json:"latency_p50_ms"`
	P99MS              float64 `json:"latency_p99_ms"`
	MaxMS              float64 `json:"latency_max_ms"`
}

func (s *runState) snapshot() statusSnapshot {
	p50, p99, max := s.latencySnapshot()
	lastStock, _ := s.lastStock.Load().(string)
	pool := s.replayPoolStats()
	elapsed := time.Since(s.started).Seconds()
	activeCancels := s.activeCancels.Load()
	passiveCancels := s.passiveCancels.Load()
	return statusSnapshot{
		Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
		ElapsedSec:         elapsed,
		Messages:           s.messages.Load(),
		Relevant:           s.relevant.Load(),
		Commands:           s.commands.Load(),
		Attempts:           s.attempts.Load(),
		Overloads:          s.overloads.Load(),
		Batches:            s.batches.Load(),
		Placements:         s.placements.Load(),
		Executions:         s.executions.Load(),
		Cancels:            s.cancels.Load(),
		ActiveCancels:      activeCancels,
		PassiveCancels:     passiveCancels,
		CleanupCancels:     s.cleanupCancels.Load(),
		ActiveCancelRate:   ratePerSecond(activeCancels, elapsed),
		PassiveCancelRate:  ratePerSecond(passiveCancels, elapsed),
		Replaces:           s.replaces.Load(),
		Skipped:            s.skipped.Load(),
		Errors:             s.errors.Load(),
		SourceLoops:        s.sourceLoops.Load(),
		LiveOrders:         s.liveOrders.Load(),
		QueueDepth:         pool.QueueDepth,
		PoolWorkers:        pool.Workers,
		PoolIdle:           pool.Idle,
		PoolQueued:         pool.Queued,
		PoolPending:        pool.Pending,
		PoolCapacity:       pool.Capacity,
		LastStock:          lastStock,
		CommandRate:        s.currentCommandRate(),
		AverageCommandRate: ratePerSecond(s.commands.Load(), elapsed),
		P50MS:              float64(p50) / float64(time.Millisecond),
		P99MS:              float64(p99) / float64(time.Millisecond),
		MaxMS:              float64(max) / float64(time.Millisecond),
	}
}
