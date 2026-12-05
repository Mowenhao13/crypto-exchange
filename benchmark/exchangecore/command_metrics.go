package exchangecore

const (
	commandMetricMove uint8 = iota
	commandMetricPlaceGTC
	commandMetricCancel
	commandMetricPlaceIOC
	commandMetricReduce
	commandMetricPlaceFOKBudget
	commandMetricUnknown
	commandMetricCount
)

var commandMetricNames = [commandMetricCount]string{
	"move",
	"place_GTC",
	"cancel",
	"place_IOC",
	"reduce",
	"place_FOK_BUDGET",
	"unknown",
}

func commandMetricIndex(command Command) uint8 {
	switch command.Kind {
	case CommandMove:
		return commandMetricMove
	case CommandCancel:
		return commandMetricCancel
	case CommandReduce:
		return commandMetricReduce
	case CommandPlace:
		switch command.OrderType {
		case BenchmarkGTC:
			return commandMetricPlaceGTC
		case BenchmarkIOC:
			return commandMetricPlaceIOC
		case BenchmarkFOKBudget:
			return commandMetricPlaceFOKBudget
		}
	}
	return commandMetricUnknown
}

const fixedHistogramSlots = 64*histogramSubBuckets + 1
const commandOperationLatencySampleStride uint64 = 64

// fixedHistogram is a single-writer, allocation-free histogram. The hiccup
// scenario currently uses one matching worker, so recording does not need a
// mutex. It is intentionally kept separate from Histogram to avoid adding a
// second lock and map update to the command completion path.
type fixedHistogram struct {
	buckets [fixedHistogramSlots]uint64
	count   uint64
	min     int64
	max     int64
	sum     int64
}

func (h *fixedHistogram) recordNanos(nanos int64) {
	if nanos < 0 {
		nanos = 0
	}
	key := histogramKey(uint64(nanos))
	h.buckets[key]++
	h.count++
	if h.count == 1 || nanos < h.min {
		h.min = nanos
	}
	if nanos > h.max {
		h.max = nanos
	}
	h.sum += nanos
}

func (h *fixedHistogram) snapshot() HistogramSnapshot {
	if h.count == 0 {
		return HistogramSnapshot{}
	}
	return HistogramSnapshot{
		Count:   h.count,
		MinNS:   h.min,
		MeanNS:  h.sum / int64(h.count),
		MaxNS:   h.max,
		P50NS:   h.percentile(50),
		P90NS:   h.percentile(90),
		P95NS:   h.percentile(95),
		P99NS:   h.percentile(99),
		P999NS:  h.percentile(99.9),
		P9999NS: h.percentile(99.99),
	}
}

func (h *fixedHistogram) percentile(percentile float64) int64 {
	target := uint64(float64(h.count) * percentile / 100.0)
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for key, count := range h.buckets {
		cumulative += count
		if cumulative >= target {
			return int64(histogramValue(uint64(key)))
		}
	}
	return h.max
}

type commandOperationMetrics struct {
	counts            [commandMetricCount]uint64
	histograms        [commandMetricCount]fixedHistogram
	sampledOperations []uint8
	commandsPerCycle  int
	position          uint64
}

func newCommandOperationMetrics(commands []Command, cycles int) *commandOperationMetrics {
	metrics := &commandOperationMetrics{
		commandsPerCycle: len(commands),
	}
	for index, command := range commands {
		operation := commandMetricIndex(command)
		metrics.counts[operation]++
		if uint64(index)&(commandOperationLatencySampleStride-1) == 0 {
			metrics.sampledOperations = append(metrics.sampledOperations, operation)
		}
	}
	for i := range metrics.counts {
		metrics.counts[i] *= uint64(maxInt(cycles, 0))
	}
	return metrics
}

// recordCompletion must be called by a single matching worker. Only a small
// deterministic sample is recorded. The completion timestamp is captured
// before this method, so recording does not extend the latency of the command
// being observed.
func (m *commandOperationMetrics) recordCompletion(nanos int64) {
	position := m.position
	m.position++
	if m.commandsPerCycle > 0 && m.position >= uint64(m.commandsPerCycle) {
		m.position = 0
	}
	if position&(commandOperationLatencySampleStride-1) != 0 {
		return
	}
	sampleIndex := position / commandOperationLatencySampleStride
	if sampleIndex >= uint64(len(m.sampledOperations)) {
		return
	}
	operation := m.sampledOperations[sampleIndex]
	if operation >= commandMetricCount {
		operation = commandMetricUnknown
	}
	m.histograms[operation].recordNanos(nanos)
}

func (m *commandOperationMetrics) snapshot(
	inputRate int,
) map[string]HiccupOperationReport {
	if m == nil {
		return nil
	}
	var total uint64
	for _, count := range m.counts {
		total += count
	}
	if total == 0 {
		return nil
	}
	report := make(map[string]HiccupOperationReport, commandMetricCount-1)
	for operation, name := range commandMetricNames {
		count := m.counts[operation]
		if count == 0 {
			continue
		}
		histogram := m.histograms[operation].snapshot()
		frequency := float64(count) / float64(total)
		report[name] = HiccupOperationReport{
			Count:             count,
			Frequency:         frequency,
			OfferedRatePerSec: float64(inputRate) * frequency,
			Latency:           histogram,
		}
	}
	return report
}
