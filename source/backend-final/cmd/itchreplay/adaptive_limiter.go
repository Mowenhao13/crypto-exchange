package main

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	defaultAdaptiveInitialRate    = 1_024
	defaultAdaptiveMinRate        = 64
	defaultAdaptiveMaxRate        = 800_000
	defaultAdaptiveRateIncrease   = 256
	defaultAdaptiveRateDecrease   = 0.70
	defaultAdaptiveAdjustInterval = 100 * time.Millisecond
	defaultOverloadBackoffMin     = 5 * time.Millisecond
	defaultOverloadBackoffMax     = 50 * time.Millisecond
)

type adaptiveRateLimiter struct {
	limiter *rate.Limiter
	state   *runState

	mu             sync.Mutex
	current        float64
	min            float64
	max            float64
	increase       float64
	decrease       float64
	adjustInterval time.Duration
	lastIncrease   time.Time
	lastDecrease   time.Time
}

func newAdaptiveRateLimiter(cfg config, state *runState) *adaptiveRateLimiter {
	if !cfg.adaptiveRate {
		return nil
	}
	initial := cfg.initialCommandRate
	if initial <= 0 {
		initial = defaultAdaptiveInitialRate
	}
	minimum := cfg.minCommandRate
	if minimum <= 0 {
		minimum = defaultAdaptiveMinRate
	}
	maximum := cfg.maxCommandRate
	if maximum <= 0 {
		maximum = defaultAdaptiveMaxRate
	}
	increase := cfg.rateIncrease
	if increase <= 0 {
		increase = defaultAdaptiveRateIncrease
	}
	decrease := cfg.rateDecrease
	if decrease <= 0 || decrease >= 1 {
		decrease = defaultAdaptiveRateDecrease
	}
	adjustInterval := cfg.rateAdjustInterval
	if adjustInterval <= 0 {
		adjustInterval = defaultAdaptiveAdjustInterval
	}
	burst := cfg.maxBatchCommands
	if burst < 1 {
		burst = 1
	}
	controller := &adaptiveRateLimiter{
		limiter:        rate.NewLimiter(rate.Limit(initial), burst),
		state:          state,
		current:        initial,
		min:            minimum,
		max:            maximum,
		increase:       increase,
		decrease:       decrease,
		adjustInterval: adjustInterval,
	}
	controller.publish()
	return controller
}

func (l *adaptiveRateLimiter) WaitN(ctx context.Context, commands int) error {
	if l == nil || l.limiter == nil || commands <= 0 {
		return nil
	}
	burst := l.limiter.Burst()
	if commands > burst {
		commands = burst
	}
	return l.limiter.WaitN(ctx, commands)
}

func (l *adaptiveRateLimiter) OnSuccess(now time.Time) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.lastIncrease.IsZero() && now.Sub(l.lastIncrease) < l.adjustInterval {
		return
	}
	if !l.lastDecrease.IsZero() && now.Sub(l.lastDecrease) < l.adjustInterval {
		return
	}
	l.current = min(l.max, l.current+l.increase)
	l.lastIncrease = now
	l.setLimitLocked()
}

func (l *adaptiveRateLimiter) OnOverload(now time.Time) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.lastDecrease.IsZero() && now.Sub(l.lastDecrease) < l.adjustInterval {
		return
	}
	l.current = max(l.min, l.current*l.decrease)
	l.lastDecrease = now
	l.setLimitLocked()
}

func (l *adaptiveRateLimiter) Current() float64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.current
}

func (l *adaptiveRateLimiter) setLimitLocked() {
	l.limiter.SetLimit(rate.Limit(l.current))
	l.publish()
}

func (l *adaptiveRateLimiter) publish() {
	if l.state != nil {
		l.state.setCommandRate(l.current)
	}
}

func overloadBackoff(cfg config, retry int) time.Duration {
	minimum := cfg.overloadBackoffMin
	if minimum <= 0 {
		minimum = defaultOverloadBackoffMin
	}
	maximum := cfg.overloadBackoffMax
	if maximum <= 0 {
		maximum = defaultOverloadBackoffMax
	}
	if maximum < minimum {
		maximum = minimum
	}
	base := minimum
	for i := 0; i < retry && base < maximum; i++ {
		base *= 2
		if base > maximum {
			base = maximum
		}
	}
	jittered := time.Duration(float64(base) * (0.70 + rand.Float64()*0.60))
	if jittered < minimum {
		return minimum
	}
	if jittered > maximum {
		return maximum
	}
	return jittered
}
