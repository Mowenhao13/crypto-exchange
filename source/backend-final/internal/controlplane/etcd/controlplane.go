package etcd

import (
	"context"
	"errors"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
)

var _ controlplane.ControlPlane = (*ControlPlane)(nil)

// ControlPlane is the etcd-backed business control-plane implementation.
// K3s supplies only stable Pod identity and DNS; this type owns leadership,
// fencing epochs, routes, and trading switches.
type ControlPlane struct {
	ctx    context.Context
	client *Client
	cache  *RouteCache
}

// NewControlPlane connects to etcd, loads the initial business-control snapshot,
// and starts the Watch loop that keeps local reads current.
func NewControlPlane(ctx context.Context, cfg Config) (*ControlPlane, error) {
	client, err := NewClient(cfg)
	if err != nil {
		return nil, err
	}
	cache := NewRouteCache(client)
	if err := cache.Start(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}
	return &ControlPlane{ctx: ctx, client: client, cache: cache}, nil
}

// Snapshot returns the local immutable business-control snapshot.
func (c *ControlPlane) Snapshot() *controlplane.RouteSnapshot {
	return c.cache.Snapshot()
}

// LookupShard returns the current authoritative shard leader without an etcd RPC.
func (c *ControlPlane) LookupShard(shardID string) (controlplane.ShardRoute, bool) {
	return c.cache.LookupShard(shardID)
}

// LookupMarket returns the symbol metadata without an etcd RPC.
func (c *ControlPlane) LookupMarket(symbol string) (controlplane.Market, bool) {
	return c.cache.LookupMarket(symbol)
}

// LookupMarketRoute resolves symbol -> authoritative shard leader without an etcd RPC.
func (c *ControlPlane) LookupMarketRoute(symbol string) (controlplane.ShardRoute, bool) {
	return c.cache.LookupMarketRoute(symbol)
}

// TradingMode returns the current business trading switch without an etcd RPC.
func (c *ControlPlane) TradingMode() controlplane.TradingMode {
	return c.cache.TradingMode()
}

// Campaign competes for shard leadership and allocates a monotonically increasing Epoch.
func (c *ControlPlane) Campaign(shardID, primaryID, endpoint, replEndpoint string, ttl time.Duration) (controlplane.Leadership, error) {
	if c == nil || c.client == nil {
		return nil, errors.New("controlplane/etcd: nil control plane")
	}
	ttlSeconds := int(ttl / time.Second)
	if ttlSeconds <= 0 {
		ttlSeconds = int(defaultElectionTTLSeconds)
	}
	return NewShardElector(c.client).Campaign(c.ctx, shardID, primaryID, endpoint, replEndpoint, ttlSeconds)
}

// RegisterService registers a lease-backed service instance in etcd.
func (c *ControlPlane) RegisterService(ctx context.Context, info ServiceInfo, ttl time.Duration) (*LeaseHandle, error) {
	if c == nil || c.client == nil {
		return nil, errors.New("controlplane/etcd: nil control plane")
	}
	ttlSeconds := int64(ttl / time.Second)
	if ttlSeconds <= 0 {
		ttlSeconds = defaultServiceTTLSeconds
	}
	return NewServiceRegistry(c.client).Register(ctx, info, ttlSeconds)
}

// RawClient exposes the client only for bootstrap/control-plane administration.
func (c *ControlPlane) RawClient() *Client {
	return c.client
}

// Close stops the Watch loop and closes the etcd client.
func (c *ControlPlane) Close() error {
	if c == nil {
		return nil
	}
	if c.cache != nil {
		c.cache.Close()
	}
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}
