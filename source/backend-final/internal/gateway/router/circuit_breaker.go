package router

import (
	"sync"
	"time"
)

type breakerState uint8

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

// BreakerConfig is the per-shard circuit policy.
type BreakerConfig struct {
	Window         time.Duration
	BucketWidth    time.Duration
	MinRequests    int
	FailureRatio   float64
	OpenCooldown   time.Duration
	HalfOpenProbes int
	Now            func() time.Time
}

func (c BreakerConfig) normalized() BreakerConfig {
	if c.Window <= 0 {
		c.Window = 10 * time.Second
	}
	if c.BucketWidth <= 0 {
		c.BucketWidth = time.Second
	}
	if c.Window < c.BucketWidth {
		c.Window = c.BucketWidth
	}
	if c.MinRequests <= 0 {
		c.MinRequests = 20
	}
	if c.FailureRatio <= 0 || c.FailureRatio > 1 {
		c.FailureRatio = 0.5
	}
	if c.OpenCooldown <= 0 {
		c.OpenCooldown = 3 * time.Second
	}
	if c.HalfOpenProbes <= 0 {
		c.HalfOpenProbes = 3
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

type breakerBucket struct {
	second int64
	ok     int
	fail   int
}

type circuitBreaker struct {
	config BreakerConfig

	mu           sync.Mutex
	state        breakerState
	buckets      []breakerBucket
	openedAt     time.Time
	halfOpenLeft int
}

func newCircuitBreaker(config BreakerConfig) *circuitBreaker {
	config = config.normalized()
	n := int((config.Window + config.BucketWidth - 1) / config.BucketWidth)
	return &circuitBreaker{config: config, buckets: make([]breakerBucket, n)}
}

func (b *circuitBreaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.config.Now()
	switch b.state {
	case breakerOpen:
		if now.Sub(b.openedAt) < b.config.OpenCooldown {
			return false
		}
		b.state = breakerHalfOpen
		b.halfOpenLeft = b.config.HalfOpenProbes
		fallthrough
	case breakerHalfOpen:
		if b.halfOpenLeft <= 0 {
			return false
		}
		b.halfOpenLeft--
		return true
	default:
		return true
	}
}

func (b *circuitBreaker) record(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == breakerHalfOpen {
		if success {
			// Recovery is only declared after all probes for this window pass.
			// Failed probes reopen immediately in the failure branch below.
			if b.halfOpenLeft == 0 {
				b.state = breakerClosed
				clear(b.buckets)
			}
			return
		}
		b.tripLocked()
		return
	}
	if b.state == breakerOpen {
		return
	}

	now := b.config.Now()
	b.rotateLocked(now)
	bucket := &b.buckets[int(now.UnixNano()/int64(b.config.BucketWidth))%len(b.buckets)]
	slot := now.UnixNano() / int64(b.config.BucketWidth)
	if bucket.second != slot {
		*bucket = breakerBucket{second: slot}
	}
	if success {
		bucket.ok++
	} else {
		bucket.fail++
	}

	total := 0
	fail := 0
	for i := range b.buckets {
		if b.buckets[i].second == 0 {
			continue
		}
		total += b.buckets[i].ok + b.buckets[i].fail
		fail += b.buckets[i].fail
	}
	if total >= b.config.MinRequests && float64(fail)/float64(total) > b.config.FailureRatio {
		b.tripLocked()
	}
}

func (b *circuitBreaker) tripLocked() {
	b.state = breakerOpen
	b.openedAt = b.config.Now()
	b.halfOpenLeft = 0
}

func (b *circuitBreaker) rotateLocked(now time.Time) {
	minSlot := now.UnixNano()/int64(b.config.BucketWidth) - int64(len(b.buckets)) + 1
	for i := range b.buckets {
		if b.buckets[i].second < minSlot {
			b.buckets[i] = breakerBucket{}
		}
	}
}

func (b *circuitBreaker) isOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == breakerOpen
}
