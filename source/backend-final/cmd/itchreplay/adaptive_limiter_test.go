package main

import (
	"testing"
	"time"
)

func TestAdaptiveRateLimiterAIMDAdjustments(t *testing.T) {
	state := newRunState()
	cfg := config{
		adaptiveRate:       true,
		initialCommandRate: 1_000,
		minCommandRate:     100,
		maxCommandRate:     2_000,
		rateIncrease:       100,
		rateDecrease:       0.70,
		rateAdjustInterval: 100 * time.Millisecond,
		maxBatchCommands:   128,
	}
	limiter := newAdaptiveRateLimiter(cfg, state)
	start := time.Unix(1_000, 0)

	limiter.OnSuccess(start)
	if got := limiter.Current(); got != 1_100 {
		t.Fatalf("rate after first success=%v want=1100", got)
	}
	limiter.OnSuccess(start.Add(50 * time.Millisecond))
	if got := limiter.Current(); got != 1_100 {
		t.Fatalf("debounced success rate=%v want=1100", got)
	}
	limiter.OnSuccess(start.Add(100 * time.Millisecond))
	if got := limiter.Current(); got != 1_200 {
		t.Fatalf("rate after second window=%v want=1200", got)
	}

	limiter.OnOverload(start.Add(150 * time.Millisecond))
	if got := limiter.Current(); got != 840 {
		t.Fatalf("rate after overload=%v want=840", got)
	}
	limiter.OnOverload(start.Add(175 * time.Millisecond))
	if got := limiter.Current(); got != 840 {
		t.Fatalf("debounced overload rate=%v want=840", got)
	}
	if got := state.currentCommandRate(); got != 840 {
		t.Fatalf("published rate=%v want=840", got)
	}
}

func TestOverloadBackoffStaysWithinJitteredBounds(t *testing.T) {
	cfg := config{
		overloadBackoffMin: 5 * time.Millisecond,
		overloadBackoffMax: 50 * time.Millisecond,
	}
	for retry := 0; retry < 20; retry++ {
		delay := overloadBackoff(cfg, retry)
		if delay < cfg.overloadBackoffMin || delay > cfg.overloadBackoffMax {
			t.Fatalf("retry %d delay=%v outside [%v,%v]",
				retry,
				delay,
				cfg.overloadBackoffMin,
				cfg.overloadBackoffMax,
			)
		}
	}
}
