package exchangecore

import (
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	histogram := NewHistogram()
	for i := 1; i <= 10_000; i++ {
		histogram.Record(time.Duration(i) * time.Microsecond)
	}
	snapshot := histogram.Snapshot()
	if snapshot.Count != 10_000 {
		t.Fatalf("count = %d", snapshot.Count)
	}
	if snapshot.MinNS != int64(time.Microsecond) {
		t.Fatalf("min = %d", snapshot.MinNS)
	}
	if snapshot.P50NS < int64(4*time.Millisecond) || snapshot.P50NS > int64(6*time.Millisecond) {
		t.Fatalf("p50 = %d", snapshot.P50NS)
	}
	if snapshot.P99NS < int64(9*time.Millisecond) || snapshot.P99NS > int64(11*time.Millisecond) {
		t.Fatalf("p99 = %d", snapshot.P99NS)
	}
	if snapshot.P9999NS < int64(9*time.Millisecond) {
		t.Fatalf("p99.99 = %d", snapshot.P9999NS)
	}
}
