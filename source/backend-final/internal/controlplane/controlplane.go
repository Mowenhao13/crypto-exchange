// Package controlplane defines the business control-plane contract.
//
// K3s and etcd have different responsibilities:
//   - K3s provides orchestration, stable pod identity, and Headless-Service DNS.
//   - etcd stores strongly consistent business-control state: shard leadership,
//     fencing epochs, authoritative routes, and trading switches.
//
// Routing and switches are read from a local atomic snapshot on the data path;
// the implementation uses etcd Watch to keep that snapshot current and never
// issues control-plane RPCs for normal order traffic.
package controlplane

import "time"

// TradingMode is the cluster-wide business trading switch.
type TradingMode string

const (
	TradingModeNormal     TradingMode = "NORMAL"
	TradingModeCancelOnly TradingMode = "CANCEL_ONLY"
	TradingModeHalted     TradingMode = "HALTED"
)

// ShardState describes whether a shard route is eligible for new orders.
type ShardState string

const (
	ShardStateActive    ShardState = "ACTIVE"
	ShardStateDraining  ShardState = "DRAINING"
	ShardStateMigrating ShardState = "MIGRATING"
)

// Market is the authoritative symbol-to-shard mapping.
type Market struct {
	Symbol   string `json:"symbol"`
	ShardID  string `json:"shard_id"`
	TickSize string `json:"tick_size,omitempty"`
	LotSize  string `json:"lot_size,omitempty"`
	Status   string `json:"status,omitempty"`
}

// ShardLeader is the single authoritative control-plane record for one shard.
// Leader identity, service addresses, lease relation, and fencing epoch are
// deliberately co-located so readers cannot observe a torn route/epoch pair.
type ShardLeader struct {
	ShardID      string     `json:"shard_id"`
	PrimaryID    string     `json:"primary_id"`
	Endpoint     string     `json:"endpoint"`
	ReplEndpoint string     `json:"repl_endpoint,omitempty"`
	Epoch        uint64     `json:"epoch"`
	State        ShardState `json:"state"`
	UpdatedAt    time.Time  `json:"updated_at"`
	// LeaseRevision mirrors Epoch for operators. Both are sourced from the
	// etcd election proposal CreateRevision.
	LeaseRevision uint64 `json:"lease_revision,omitempty"`
}

// ShardRoute is retained as a compatibility alias for call sites that still
// describe the leader record as a route. New code should use ShardLeader.
type ShardRoute = ShardLeader

// Leadership is held by the elected shard primary.
type Leadership interface {
	ShardID() string
	Epoch() uint64
	Lost() <-chan struct{}
	Resign() error
}

// RouteSnapshot is an immutable point-in-time view of business control state.
type RouteSnapshot struct {
	TradingMode TradingMode
	Shards      map[string]ShardRoute
	Markets     map[string]Market
	Revision    int64
}

// ControlPlane is the business control-plane interface used by services.
// Implementations must make normal reads local and non-blocking.
type ControlPlane interface {
	Snapshot() *RouteSnapshot
	LookupShard(shardID string) (ShardRoute, bool)
	LookupMarket(symbol string) (Market, bool)
	LookupMarketRoute(symbol string) (ShardRoute, bool)
	TradingMode() TradingMode
	Campaign(shardID, primaryID, endpoint, replEndpoint string, ttl time.Duration) (Leadership, error)
	Close() error
}
