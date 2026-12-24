package router

import (
	"sync"
)

// breakerPool isolates circuit state per shard/endpoint pair.
type breakerPool struct {
	config BreakerConfig
	mu     sync.Mutex
	items  map[string]*circuitBreaker
}

func newBreakerPool(config BreakerConfig) *breakerPool {
	return &breakerPool{config: config.normalized(), items: make(map[string]*circuitBreaker)}
}

func (p *breakerPool) get(key string) *circuitBreaker {
	p.mu.Lock()
	defer p.mu.Unlock()
	if b := p.items[key]; b != nil {
		return b
	}
	b := newCircuitBreaker(p.config)
	p.items[key] = b
	return b
}

func (p *breakerPool) anyOpen() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range p.items {
		if b.isOpen() {
			return true
		}
	}
	return false
}
