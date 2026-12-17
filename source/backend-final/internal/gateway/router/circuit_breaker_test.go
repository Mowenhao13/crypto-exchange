package router

import (
	"testing"
	"time"
)

func TestCircuitBreakerOpensAndHalfOpenRecovers(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cb := newCircuitBreaker(BreakerConfig{
		Window: 10 * time.Second, BucketWidth: time.Second, MinRequests: 4,
		FailureRatio: 0.5, OpenCooldown: time.Second, HalfOpenProbes: 2,
		Now: func() time.Time { return now },
	})
	for i := 0; i < 4; i++ {
		if !cb.allow() {
			t.Fatal("closed breaker rejected request")
		}
		cb.record(false)
	}
	if !cb.isOpen() {
		t.Fatal("breaker should be open after failure threshold")
	}
	if cb.allow() {
		t.Fatal("open breaker allowed request during cooldown")
	}

	now = now.Add(time.Second)
	if !cb.allow() || !cb.allow() {
		t.Fatal("half-open probes were not admitted")
	}
	cb.record(true)
	if cb.isOpen() {
		t.Fatal("breaker reopened before all half-open probes completed")
	}
	cb.record(true)
	if cb.isOpen() {
		t.Fatal("breaker remained open after successful probes")
	}
	if !cb.allow() {
		t.Fatal("recovered breaker should allow traffic")
	}
}
