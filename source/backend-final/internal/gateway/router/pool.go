package router

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
)

// PoolConfig bounds the matching-core connection fan-out per shard.
type PoolConfig struct {
	ConnectionsPerShard int
	RPCTimeout          time.Duration
}

func (c PoolConfig) normalized() PoolConfig {
	if c.ConnectionsPerShard <= 0 {
		c.ConnectionsPerShard = 8
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 3 * time.Second
	}
	return c
}

type shardPool struct {
	clients []*matchingrpc.Client
	next    uint64
	mu      sync.Mutex
}

// ClientPool is a fixed, per-shard matchingrpc connection pool.
//
// matchingrpc.Client serializes one connection. Multiple connections are used
// here to remove the single-mutex head-of-line bottleneck while keeping the
// existing wire protocol unchanged.
type ClientPool struct {
	config PoolConfig
	mu     sync.RWMutex
	shards map[string]*shardPool
	closed bool
}

func NewClientPool(config PoolConfig) *ClientPool {
	return &ClientPool{
		config: config.normalized(),
		shards: make(map[string]*shardPool),
	}
}

func (p *ClientPool) Send(ctx context.Context, endpoint string, req matchingrpc.Request) (matchingrpc.Response, error) {
	pool, err := p.poolFor(endpoint)
	if err != nil {
		return matchingrpc.Response{}, err
	}

	pool.mu.Lock()
	idx := int(pool.next % uint64(len(pool.clients)))
	pool.next++
	client := pool.clients[idx]
	pool.mu.Unlock()

	return client.Send(ctx, req)
}

func (p *ClientPool) poolFor(endpoint string) (*shardPool, error) {
	if endpoint == "" {
		return nil, fmt.Errorf("gateway/router: empty matching-core endpoint")
	}

	p.mu.RLock()
	sp := p.shards[endpoint]
	closed := p.closed
	p.mu.RUnlock()
	if closed {
		return nil, fmt.Errorf("gateway/router: client pool closed")
	}
	if sp != nil {
		return sp, nil
	}

	// Idempotent slow-path creation. The control-plane watch can deliver the
	// same endpoint concurrently to many requests.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("gateway/router: client pool closed")
	}
	if sp = p.shards[endpoint]; sp != nil {
		return sp, nil
	}
	sp = &shardPool{clients: make([]*matchingrpc.Client, p.config.ConnectionsPerShard)}
	for i := range sp.clients {
		sp.clients[i] = matchingrpc.NewClient("tcp", endpoint, p.config.RPCTimeout)
	}
	p.shards[endpoint] = sp
	return sp, nil
}

func (p *ClientPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	for endpoint, sp := range p.shards {
		for _, client := range sp.clients {
			if err := client.Close(); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("close %s: %w", endpoint, err)
			}
		}
	}
	clear(p.shards)
	return firstErr
}

// EndpointHash is used for metrics/tests that need a stable shard bucket.
func EndpointHash(endpoint string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(endpoint))
	return h.Sum64()
}
