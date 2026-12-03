package exchangecore

import (
	"math/bits"
	"sort"
	"sync"
	"time"
)

const histogramSubBuckets = 1024

// Histogram is a bounded-memory log-linear ns histogram. Bucket resolution is
// finer than one percent, close to HdrHistogram's three-significant-digit mode.
type Histogram struct {
	mu      sync.Mutex
	buckets map[uint64]uint64
	count   uint64
	min     int64
	max     int64
	sum     int64
}

func NewHistogram() *Histogram {
	return &Histogram{
		buckets: make(map[uint64]uint64),
		min:     -1,
	}
}

func (h *Histogram) Record(duration time.Duration) {
	h.RecordNanos(duration.Nanoseconds())
}

func (h *Histogram) RecordNanos(nanos int64) {
	if nanos < 0 {
		nanos = 0
	}
	key := histogramKey(uint64(nanos))

	h.mu.Lock()
	h.buckets[key]++
	h.count++
	if h.min < 0 || nanos < h.min {
		h.min = nanos
	}
	if nanos > h.max {
		h.max = nanos
	}
	h.sum += nanos
	h.mu.Unlock()
}

func (h *Histogram) Merge(other *Histogram) {
	if other == nil {
		return
	}
	other.mu.Lock()
	buckets := make(map[uint64]uint64, len(other.buckets))
	for key, value := range other.buckets {
		buckets[key] = value
	}
	count := other.count
	minValue := other.min
	maxValue := other.max
	sum := other.sum
	other.mu.Unlock()

	h.mu.Lock()
	for key, value := range buckets {
		h.buckets[key] += value
	}
	h.count += count
	if minValue >= 0 && (h.min < 0 || minValue < h.min) {
		h.min = minValue
	}
	if maxValue > h.max {
		h.max = maxValue
	}
	h.sum += sum
	h.mu.Unlock()
}

type HistogramSnapshot struct {
	Count   uint64 `json:"count"`
	MinNS   int64  `json:"min_ns"`
	MeanNS  int64  `json:"mean_ns"`
	MaxNS   int64  `json:"max_ns"`
	P50NS   int64  `json:"p50_ns"`
	P90NS   int64  `json:"p90_ns"`
	P95NS   int64  `json:"p95_ns"`
	P99NS   int64  `json:"p99_ns"`
	P999NS  int64  `json:"p999_ns"`
	P9999NS int64  `json:"p9999_ns"`
}

func (h *Histogram) Snapshot() HistogramSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count == 0 {
		return HistogramSnapshot{}
	}
	keys := make([]uint64, 0, len(h.buckets))
	for key := range h.buckets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	return HistogramSnapshot{
		Count:   h.count,
		MinNS:   h.min,
		MeanNS:  h.sum / int64(h.count),
		MaxNS:   h.max,
		P50NS:   h.percentileLocked(keys, 50),
		P90NS:   h.percentileLocked(keys, 90),
		P95NS:   h.percentileLocked(keys, 95),
		P99NS:   h.percentileLocked(keys, 99),
		P999NS:  h.percentileLocked(keys, 99.9),
		P9999NS: h.percentileLocked(keys, 99.99),
	}
}

func (h *Histogram) percentileLocked(keys []uint64, percentile float64) int64 {
	target := uint64(float64(h.count) * percentile / 100.0)
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for _, key := range keys {
		cumulative += h.buckets[key]
		if cumulative >= target {
			return int64(histogramValue(key))
		}
	}
	return h.max
}

func histogramKey(value uint64) uint64 {
	if value == 0 {
		return 0
	}
	exponent := bits.Len64(value) - 1
	base := uint64(1) << exponent
	subBucket := ((value - base) * histogramSubBuckets) / base
	if subBucket >= histogramSubBuckets {
		subBucket = histogramSubBuckets - 1
	}
	return uint64(exponent)*histogramSubBuckets + subBucket + 1
}

func histogramValue(key uint64) uint64 {
	if key == 0 {
		return 0
	}
	key--
	exponent := int(key / histogramSubBuckets)
	subBucket := key % histogramSubBuckets
	if exponent >= 63 {
		return ^uint64(0)
	}
	base := uint64(1) << exponent
	return base + (base*(2*subBucket+1))/(2*histogramSubBuckets)
}
