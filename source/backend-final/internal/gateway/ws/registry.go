package ws

import (
	"sync"
	"sync/atomic"
	"time"
)

// Registry tracks all local live WebSocket clients for graceful shutdown and
// slow-consumer observability.
type Registry struct {
	next      atomic.Uint64
	mu        sync.RWMutex
	clients   map[uint64]*Client
	evictions []Eviction
	warnings  []Eviction
}

func NewRegistry() *Registry {
	return &Registry{clients: make(map[uint64]*Client)}
}

// NewClient allocates a stable id and registers the connection.
func (r *Registry) NewClient(stream string, conn Conn, config PolicyConfig) *Client {
	id := r.next.Add(1)
	c := newClient(id, stream, conn, config, r.recordEviction, r.recordWarning, r.remove)
	r.mu.Lock()
	r.clients[id] = c
	r.mu.Unlock()
	return c
}

func (r *Registry) remove(id uint64) {
	r.mu.Lock()
	delete(r.clients, id)
	r.mu.Unlock()
}

func (r *Registry) recordWarning(ev Eviction) {
	r.mu.Lock()
	r.warnings = append(r.warnings, ev)
	if len(r.warnings) > 1024 {
		r.warnings = r.warnings[len(r.warnings)-1024:]
	}
	r.mu.Unlock()
}

func (r *Registry) recordEviction(ev Eviction) {
	r.mu.Lock()
	r.evictions = append(r.evictions, ev)
	delete(r.clients, ev.ClientID)
	if len(r.evictions) > 1024 {
		r.evictions = r.evictions[len(r.evictions)-1024:]
	}
	r.mu.Unlock()
}

// Shutdown sends 1001 to all clients and waits up to timeout.
func (r *Registry) Shutdown(timeout time.Duration) {
	r.mu.RLock()
	clients := make([]*Client, 0, len(r.clients))
	for _, c := range r.clients {
		clients = append(clients, c)
	}
	r.mu.RUnlock()

	for _, c := range clients {
		c.Close()
	}
	deadline := time.Now().Add(timeout)
	for _, c := range clients {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		timer := time.NewTimer(remaining)
		select {
		case <-c.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (r *Registry) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.clients)
}

func (r *Registry) Warnings() []Eviction {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Eviction, len(r.warnings))
	copy(out, r.warnings)
	return out
}

func (r *Registry) Evictions() []Eviction {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Eviction, len(r.evictions))
	copy(out, r.evictions)
	return out
}
